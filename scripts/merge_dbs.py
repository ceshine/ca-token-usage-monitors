#!/usr/bin/env python3
"""Merge two token usage DuckDB databases from different machines into a new database.

Reads both input databases in READ_ONLY mode, validates their schemas against the
current application repositories, applies tool-specific merge and deduplication
rules, keeps file bookkeeping and Gemini tables from the preferred database, and
atomically writes the merged output file.
"""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from dataclasses import dataclass
from typing import Protocol, Annotated
from collections.abc import Callable

import typer
import duckdb
from rich.panel import Panel
from rich.table import Table
from rich.console import Console

from coding_agent_usage_monitors.pi_token_usage.ingestion.repository import (
    IngestionRepository as PiIngestionRepository,
)
from coding_agent_usage_monitors.codex_token_usage.ingestion.repository import (
    IngestionRepository as CodexIngestionRepository,
)
from coding_agent_usage_monitors.claude_token_usage.ingestion.repository import (
    IngestionRepository as ClaudeIngestionRepository,
)
from coding_agent_usage_monitors.gemini_token_usage.ingestion.repository import (
    IngestionRepository as GeminiIngestionRepository,
)
from coding_agent_usage_monitors.opencode_token_usage.ingestion.repository import (
    IngestionRepository as OpencodeIngestionRepository,
)
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.dedupe import SOURCE_PRIORITY
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.repository import (
    IngestionRepository as AntigravityIngestionRepository,
)

LOGGER = logging.getLogger(__name__)

APP = typer.Typer(add_completion=False, help=__doc__)

MULTI_MACHINE_NOTICE = (
    "Note: This merge tool is designed for combining token usage databases from "
    "[bold]different machines[/bold]. File bookkeeping tables and Gemini tables are "
    "kept from the preferred database only."
)

GEMINI_TABLES: tuple[str, ...] = (
    "gemini_ingestion_sources",
    "gemini_usage_events",
)

KNOWN_MIGRATION_DEFAULTS: dict[tuple[str, str], str] = {
    ("pi_usage_events", "source_type"): "'message'",
    ("antigravity_usage_events", "model_id"): "CAST(NULL AS BIGINT)",
}


class SchemaDriftError(RuntimeError):
    """Raised when an input database has an incompatible schema."""


class MergeAbortedError(RuntimeError):
    """Raised when the user aborts the merge before output creation."""


class _RepositoryProtocol(Protocol):
    """Minimal protocol shared by all monitor IngestionRepository classes."""

    def __init__(self, database_path: Path) -> None: ...

    def ensure_schema(self) -> None: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class _ToolSpec:
    """Metadata describing a monitor tool's repository and owned tables."""

    name: str
    repo_cls: type[_RepositoryProtocol]
    tables: tuple[str, ...]
    bookkeeping_table: str | None = None
    is_gemini: bool = False


TOOL_SPECS: tuple[_ToolSpec, ...] = (
    _ToolSpec(
        name="codex",
        repo_cls=CodexIngestionRepository,
        tables=("codex_session_metadata", "codex_session_details", "codex_ingestion_files"),
        bookkeeping_table="codex_ingestion_files",
    ),
    _ToolSpec(
        name="claude",
        repo_cls=ClaudeIngestionRepository,
        tables=("claude_session_metadata", "claude_usage_events", "claude_ingestion_files"),
        bookkeeping_table="claude_ingestion_files",
    ),
    _ToolSpec(
        name="pi",
        repo_cls=PiIngestionRepository,
        tables=("pi_session_metadata", "pi_usage_events", "pi_ingestion_files"),
        bookkeeping_table="pi_ingestion_files",
    ),
    _ToolSpec(
        name="opencode",
        repo_cls=OpencodeIngestionRepository,
        tables=("opencode_sessions", "opencode_message_usage"),
        bookkeeping_table=None,
    ),
    _ToolSpec(
        name="antigravity",
        repo_cls=AntigravityIngestionRepository,
        tables=("antigravity_usage_events", "antigravity_ingestion_files"),
        bookkeeping_table="antigravity_ingestion_files",
    ),
    _ToolSpec(
        name="gemini",
        repo_cls=GeminiIngestionRepository,
        tables=GEMINI_TABLES,
        bookkeeping_table=None,
        is_gemini=True,
    ),
)

_IMMUTABLE_EVENT_PKS: dict[str, tuple[str, ...]] = {
    "codex_session_details": ("session_id", "total_tokens_cumulative"),
    "claude_usage_events": ("session_id", "message_id", "request_id"),
    "pi_usage_events": ("session_id", "message_id"),
}

_TIMESTAMP_UPSERT_TABLES: dict[str, tuple[str, str]] = {
    "codex_session_metadata": ("session_id", "ingested_at"),
    "claude_session_metadata": ("session_id", "ingested_at"),
    "pi_session_metadata": ("session_id", "ingested_at"),
    "opencode_sessions": ("session_id", "updated_at"),
    "opencode_message_usage": ("message_id", "source_time_updated_ms"),
}


@dataclass(frozen=True)
class ColumnSpec:
    """Column name and DuckDB data type metadata."""

    name: str
    data_type: str


@dataclass(frozen=True)
class TableMergeStats:
    """Per-table row counts and merge action summary."""

    table_name: str
    preferred_rows: int | None
    other_rows: int | None
    merged_rows: int | None
    action: str


@dataclass(frozen=True)
class MergeReport:
    """Summary of a completed database merge operation."""

    stats: list[TableMergeStats]
    warnings: list[str]
    discarded_gemini_tables: dict[str, int]


def _sql_quote_path(path: Path) -> str:
    """Return SQL-safe single-quoted path literal for DuckDB SQL text.

    Args:
        path (Path): Filesystem path to escape.

    Returns:
        str: Escaped path string suitable for single-quoted DuckDB SQL literals.
    """
    return str(path).replace("'", "''")


def _make_temp_path(output_path: Path) -> Path:
    """Generate a non-existent sibling temporary path for the merged database.

    Args:
        output_path (Path): Final target output path.

    Returns:
        Path: Non-existent sibling path for staging the merge.
    """
    candidate = output_path.with_name(f"{output_path.name}.merging")
    counter = 1
    while candidate.exists() or candidate.with_name(f"{candidate.name}.wal").exists():
        candidate = output_path.with_name(f"{output_path.name}.merging.{counter}")
        counter += 1
    return candidate


def _cleanup_duckdb_file(db_path: Path) -> None:
    """Remove a temporary DuckDB file and its WAL file if present.

    Args:
        db_path (Path): Path to the temporary DuckDB database file.
    """
    db_path.unlink(missing_ok=True)
    wal_path = db_path.with_name(f"{db_path.name}.wal")
    wal_path.unlink(missing_ok=True)


def _source_priority_sql(column_expr: str) -> str:
    """Build a SQL CASE expression mapping discovery_source values to numeric priorities.

    Args:
        column_expr (str): SQL column reference (e.g., 'EXCLUDED.discovery_source').

    Returns:
        str: SQL CASE expression evaluating to the numeric priority from SOURCE_PRIORITY.
    """
    when_clauses = " ".join(
        f"WHEN '{source.replace(chr(39), chr(39) * 2)}' THEN {priority}"
        for source, priority in sorted(SOURCE_PRIORITY.items(), key=lambda item: item[1])
    )
    return f"CASE {column_expr} {when_clauses} ELSE 999 END"


def inspect_database_schema(conn: duckdb.DuckDBPyConnection, catalog: str) -> dict[str, list[ColumnSpec]]:
    """Read base tables and ordered column specifications from an attached catalog.

    Args:
        conn (duckdb.DuckDBPyConnection): Active DuckDB connection.
        catalog (str): Attached catalog name (e.g., 'pref', 'other', or 'ref').

    Returns:
        dict[str, list[ColumnSpec]]: Mapping of table name to ordered column specs.
    """
    rows = conn.execute(
        """
SELECT c.table_name, c.column_name, c.data_type
FROM information_schema.columns AS c
JOIN information_schema.tables AS t
    ON c.table_catalog = t.table_catalog
    AND c.table_schema = t.table_schema
    AND c.table_name = t.table_name
WHERE c.table_catalog = ?
    AND c.table_schema = 'main'
    AND t.table_type = 'BASE TABLE'
ORDER BY c.table_name, c.ordinal_position
        """,
        [catalog],
    ).fetchall()

    schema: dict[str, list[ColumnSpec]] = {}
    for table_name, column_name, data_type in rows:
        schema.setdefault(str(table_name), []).append(ColumnSpec(name=str(column_name), data_type=str(data_type)))
    return schema


def load_reference_schema() -> dict[str, list[ColumnSpec]]:
    """Generate the canonical reference schema from all 6 IngestionRepository classes.

    Creates a temporary DuckDB file and sequentially initializes each repository's
    `ensure_schema()`, closing each repository before opening the next.

    Returns:
        dict[str, list[ColumnSpec]]: Reference schema mapping table name to column specs.
    """
    with tempfile.TemporaryDirectory(prefix="merge_dbs_ref_") as tmp_dir:
        ref_path = Path(tmp_dir) / "reference.duckdb"
        for tool_spec in TOOL_SPECS:
            repo = tool_spec.repo_cls(ref_path)
            try:
                repo.ensure_schema()
            finally:
                repo.close()

        conn = duckdb.connect(":memory:")
        try:
            ref_sql = _sql_quote_path(ref_path)
            _ = conn.execute(f"ATTACH '{ref_sql}' AS ref (READ_ONLY)")
            return inspect_database_schema(conn, "ref")
        finally:
            conn.close()


def validate_schema(
    db_label: str,
    actual: dict[str, list[ColumnSpec]],
    reference: dict[str, list[ColumnSpec]],
) -> tuple[dict[str, dict[str, str]], list[str]]:
    """Validate an input database schema against the canonical reference schema.

    Raises `SchemaDriftError` on unknown tables, extra columns, missing required
    columns, or column data type mismatches. Known historical migrations are
    upgraded on read with a warning.

    Args:
        db_label (str): Human-readable label for the database (e.g., 'preferred' or 'other').
        actual (dict[str, list[ColumnSpec]]): Observed schema from the input database.
        reference (dict[str, list[ColumnSpec]]): Canonical schema from the repositories.

    Returns:
        tuple[dict[str, dict[str, str]], list[str]]: A tuple of:
            - Per-table column default SQL expression overrides for known migrations.
            - List of warning messages generated for known migrations.

    Raises:
        SchemaDriftError: If any unsupported schema drift is detected.
    """
    unknown_tables = sorted(set(actual) - set(reference))
    if unknown_tables:
        joined = ", ".join(unknown_tables)
        raise SchemaDriftError(f"Unknown table(s) in {db_label} database: {joined}")

    overrides: dict[str, dict[str, str]] = {}
    warnings: list[str] = []

    for table_name in sorted(actual):
        actual_cols = {col.name: col.data_type for col in actual[table_name]}
        ref_cols = {col.name: col.data_type for col in reference[table_name]}

        extra_cols = sorted(set(actual_cols) - set(ref_cols))
        if extra_cols:
            joined = ", ".join(extra_cols)
            raise SchemaDriftError(f"Extra unknown column(s) in {db_label} database table '{table_name}': {joined}")

        for col_spec in reference[table_name]:
            if col_spec.name in actual_cols:
                actual_type = actual_cols[col_spec.name]
                if actual_type != col_spec.data_type:
                    raise SchemaDriftError(
                        f"Column type mismatch in {db_label} database table '{table_name}', "
                        + f"column '{col_spec.name}': expected {col_spec.data_type}, got {actual_type}"
                    )
            else:
                migration_key = (table_name, col_spec.name)
                if migration_key in KNOWN_MIGRATION_DEFAULTS:
                    default_expr = KNOWN_MIGRATION_DEFAULTS[migration_key]
                    overrides.setdefault(table_name, {})[col_spec.name] = default_expr
                    warning_msg = (
                        f"Schema migration in {db_label} database: table '{table_name}' is missing "
                        f"column '{col_spec.name}'; applying default {default_expr} on read."
                    )
                    warnings.append(warning_msg)
                    LOGGER.warning("%s", warning_msg)
                else:
                    raise SchemaDriftError(
                        f"Missing required column '{col_spec.name}' in {db_label} database table '{table_name}'"
                    )

    return overrides, warnings


def _count_rows(conn: duckdb.DuckDBPyConnection, table_ref: str) -> int:
    """Return the exact row count of a qualified table reference.

    Args:
        conn (duckdb.DuckDBPyConnection): Active DuckDB connection.
        table_ref (str): Qualified or unqualified table name.

    Returns:
        int: Row count in the table.
    """
    row = conn.execute(f"SELECT COUNT(*) FROM {table_ref}").fetchone()
    return int(row[0]) if row is not None else 0


def _build_column_projection(
    table_name: str,
    reference: dict[str, list[ColumnSpec]],
    overrides: dict[str, dict[str, str]],
) -> tuple[str, str]:
    """Build explicit target column list and SELECT projection expressions.

    Args:
        table_name (str): Name of the target table.
        reference (dict[str, list[ColumnSpec]]): Canonical reference schema.
        overrides (dict[str, dict[str, str]]): Per-table missing-column default expressions.

    Returns:
        tuple[str, str]: Tuple of (target_columns_sql, select_expressions_sql).
    """
    col_names = [col.name for col in reference[table_name]]
    table_overrides = overrides.get(table_name, {})
    target_cols_sql = ", ".join(col_names)
    select_exprs_sql = ", ".join(
        f"{table_overrides[col]} AS {col}" if col in table_overrides else col for col in col_names
    )
    return target_cols_sql, select_exprs_sql


def _copy_table_rows(
    conn: duckdb.DuckDBPyConnection,
    catalog: str,
    table_name: str,
    reference: dict[str, list[ColumnSpec]],
    overrides: dict[str, dict[str, str]],
) -> None:
    """Insert all rows from a source catalog table into the main output table.

    Args:
        conn (duckdb.DuckDBPyConnection): Output DuckDB connection with attached inputs.
        catalog (str): Attached catalog name ('pref' or 'other').
        table_name (str): Table name to copy.
        reference (dict[str, list[ColumnSpec]]): Canonical reference schema.
        overrides (dict[str, dict[str, str]]): Missing-column default overrides for the catalog.
    """
    target_cols, select_exprs = _build_column_projection(table_name, reference, overrides)
    _ = conn.execute(f"INSERT INTO {table_name} ({target_cols}) SELECT {select_exprs} FROM {catalog}.{table_name}")


def _merge_immutable_event_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    pk_cols: tuple[str, ...],
    has_pref: bool,
    has_other: bool,
    reference: dict[str, list[ColumnSpec]],
    pref_overrides: dict[str, dict[str, str]],
    other_overrides: dict[str, dict[str, str]],
) -> None:
    """Merge an immutable event table keeping preferred rows on primary-key conflicts.

    Args:
        conn (duckdb.DuckDBPyConnection): Output DuckDB connection with attached inputs.
        table_name (str): Table name to merge.
        pk_cols (tuple[str, ...]): Primary key column names.
        has_pref (bool): Whether the table exists in the preferred database.
        has_other (bool): Whether the table exists in the other database.
        reference (dict[str, list[ColumnSpec]]): Canonical reference schema.
        pref_overrides (dict[str, dict[str, str]]): Preferred DB migration overrides.
        other_overrides (dict[str, dict[str, str]]): Other DB migration overrides.
    """
    if has_pref:
        _copy_table_rows(conn, "pref", table_name, reference, pref_overrides)
    if has_other:
        target_cols, select_exprs = _build_column_projection(table_name, reference, other_overrides)
        pk_sql = ", ".join(pk_cols)
        _ = conn.execute(
            f"""
INSERT INTO {table_name} ({target_cols})
SELECT {select_exprs} FROM other.{table_name}
ON CONFLICT ({pk_sql}) DO NOTHING
            """
        )


def _merge_timestamp_upsert_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    pk_col: str,
    ts_col: str,
    has_pref: bool,
    has_other: bool,
    reference: dict[str, list[ColumnSpec]],
    pref_overrides: dict[str, dict[str, str]],
    other_overrides: dict[str, dict[str, str]],
) -> None:
    """Merge a table keeping the row with the strictly newer timestamp/version column.

    Because the conflict predicate uses strict `>`, ties preserve the preferred DB's row.

    Args:
        conn (duckdb.DuckDBPyConnection): Output DuckDB connection with attached inputs.
        table_name (str): Table name to merge.
        pk_col (str): Single primary key column name.
        ts_col (str): Comparison column name (higher value wins).
        has_pref (bool): Whether the table exists in the preferred database.
        has_other (bool): Whether the table exists in the other database.
        reference (dict[str, list[ColumnSpec]]): Canonical reference schema.
        pref_overrides (dict[str, dict[str, str]]): Preferred DB migration overrides.
        other_overrides (dict[str, dict[str, str]]): Other DB migration overrides.
    """
    if has_pref:
        _copy_table_rows(conn, "pref", table_name, reference, pref_overrides)
    if has_other:
        target_cols, select_exprs = _build_column_projection(table_name, reference, other_overrides)
        update_cols = [col.name for col in reference[table_name] if col.name != pk_col]
        set_clause = ",\n    ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
        _ = conn.execute(
            f"""
INSERT INTO {table_name} ({target_cols})
SELECT {select_exprs} FROM other.{table_name}
ON CONFLICT ({pk_col}) DO UPDATE SET
    {set_clause}
WHERE EXCLUDED.{ts_col} > {table_name}.{ts_col}
            """
        )


def _merge_antigravity_events_table(
    conn: duckdb.DuckDBPyConnection,
    has_pref: bool,
    has_other: bool,
    reference: dict[str, list[ColumnSpec]],
    pref_overrides: dict[str, dict[str, str]],
    other_overrides: dict[str, dict[str, str]],
) -> None:
    """Merge `antigravity_usage_events` with merge-preserving upsert and superseded-key cleanup.

    Args:
        conn (duckdb.DuckDBPyConnection): Output DuckDB connection with attached inputs.
        has_pref (bool): Whether the table exists in the preferred database.
        has_other (bool): Whether the table exists in the other database.
        reference (dict[str, list[ColumnSpec]]): Canonical reference schema.
        pref_overrides (dict[str, dict[str, str]]): Preferred DB migration overrides.
        other_overrides (dict[str, dict[str, str]]): Other DB migration overrides.
    """
    table_name = "antigravity_usage_events"
    if has_pref:
        _copy_table_rows(conn, "pref", table_name, reference, pref_overrides)
    if has_other:
        target_cols, select_exprs = _build_column_projection(table_name, reference, other_overrides)
        existing_prio = _source_priority_sql("antigravity_usage_events.discovery_source")
        excluded_prio = _source_priority_sql("EXCLUDED.discovery_source")
        _ = conn.execute(
            f"""
INSERT INTO {table_name} ({target_cols})
SELECT {select_exprs} FROM other.{table_name}
ON CONFLICT (event_key) DO UPDATE SET
    discovery_source = CASE
        WHEN ({excluded_prio}) < ({existing_prio}) THEN EXCLUDED.discovery_source
        ELSE antigravity_usage_events.discovery_source
    END,
    session_id = CASE
        WHEN ({excluded_prio}) < ({existing_prio}) THEN EXCLUDED.session_id
        ELSE antigravity_usage_events.session_id
    END,
    event_timestamp = COALESCE(
        LEAST(antigravity_usage_events.event_timestamp, EXCLUDED.event_timestamp),
        EXCLUDED.event_timestamp,
        antigravity_usage_events.event_timestamp
    ),
    model_code = CASE
        WHEN antigravity_usage_events.model_code <> 'gemini-internal-model'
            THEN antigravity_usage_events.model_code
        ELSE EXCLUDED.model_code
    END,
    model_id = CASE
        WHEN antigravity_usage_events.model_code = 'gemini-internal-model'
            AND EXCLUDED.model_code <> 'gemini-internal-model'
            THEN COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id)
        ELSE COALESCE(antigravity_usage_events.model_id, EXCLUDED.model_id)
    END,
    provider_id = COALESCE(antigravity_usage_events.provider_id, EXCLUDED.provider_id),
    input_tokens = GREATEST(antigravity_usage_events.input_tokens, EXCLUDED.input_tokens),
    output_tokens = GREATEST(antigravity_usage_events.output_tokens, EXCLUDED.output_tokens),
    reasoning_tokens = GREATEST(antigravity_usage_events.reasoning_tokens, EXCLUDED.reasoning_tokens),
    total_output_tokens = GREATEST(antigravity_usage_events.total_output_tokens, EXCLUDED.total_output_tokens),
    cache_creation_tokens = GREATEST(antigravity_usage_events.cache_creation_tokens, EXCLUDED.cache_creation_tokens),
    cache_read_tokens = GREATEST(antigravity_usage_events.cache_read_tokens, EXCLUDED.cache_read_tokens),
    total_tokens = GREATEST(antigravity_usage_events.input_tokens, EXCLUDED.input_tokens)
        + GREATEST(antigravity_usage_events.cache_creation_tokens, EXCLUDED.cache_creation_tokens)
        + GREATEST(antigravity_usage_events.cache_read_tokens, EXCLUDED.cache_read_tokens)
        + GREATEST(antigravity_usage_events.total_output_tokens, EXCLUDED.total_output_tokens),
    response_id = COALESCE(antigravity_usage_events.response_id, EXCLUDED.response_id),
    provider_assigned_message_id = COALESCE(
        antigravity_usage_events.provider_assigned_message_id,
        EXCLUDED.provider_assigned_message_id
    ),
    message_id = COALESCE(antigravity_usage_events.message_id, EXCLUDED.message_id),
    ingested_at = GREATEST(antigravity_usage_events.ingested_at, EXCLUDED.ingested_at)
            """
        )

    # Remove lower-precedence provider:/message: rows superseded by promoted keys.
    _ = conn.execute(
        """
DELETE FROM antigravity_usage_events
WHERE event_key IN (
    SELECT 'provider:' || provider_assigned_message_id
    FROM antigravity_usage_events
    WHERE event_key LIKE 'response:%'
        AND provider_assigned_message_id IS NOT NULL
        AND TRIM(provider_assigned_message_id) <> ''
    UNION
    SELECT 'message:' || message_id
    FROM antigravity_usage_events
    WHERE event_key LIKE 'response:%'
        AND message_id IS NOT NULL
        AND TRIM(message_id) <> ''
    UNION
    SELECT 'message:' || message_id
    FROM antigravity_usage_events
    WHERE event_key LIKE 'provider:%'
        AND message_id IS NOT NULL
        AND TRIM(message_id) <> ''
)
        """
    )


def _validate_paths(
    preferred_db: Path,
    other_db: Path,
    output_db: Path,
    *,
    overwrite: bool,
) -> tuple[Path, Path, Path]:
    """Validate and normalize input and output database paths.

    Args:
        preferred_db (Path): Path to the preferred input database.
        other_db (Path): Path to the secondary input database.
        output_db (Path): Path to the target merged output database.
        overwrite (bool): Whether replacing an existing output file is permitted.

    Returns:
        tuple[Path, Path, Path]: Resolved `(preferred_path, other_path, output_path)`.

    Raises:
        FileNotFoundError: If either input database does not exist or is not a file.
        ValueError: If input paths are identical or output overlaps an input path.
        FileExistsError: If `output_db` exists and `overwrite` is False.
    """
    pref_path = preferred_db.expanduser().resolve()
    other_path = other_db.expanduser().resolve()
    out_path = output_db.expanduser().resolve()

    if not pref_path.exists() or not pref_path.is_file():
        raise FileNotFoundError(f"Preferred database file not found: {pref_path}")
    if not other_path.exists() or not other_path.is_file():
        raise FileNotFoundError(f"Other database file not found: {other_path}")
    if pref_path == other_path:
        raise ValueError(f"Preferred and other database paths must be different files: {pref_path}")
    if out_path in {pref_path, other_path}:
        raise ValueError(f"Output database path must not match either input database: {out_path}")
    if out_path.exists() and out_path.is_dir():
        raise ValueError(f"Output database path must be a file, not a directory: {out_path}")
    if out_path.exists() and not overwrite:
        raise FileExistsError(f"Output database already exists (pass --overwrite to replace): {out_path}")

    return pref_path, other_path, out_path


def _merge_tables(
    merge_conn: duckdb.DuckDBPyConnection,
    pref_schema: dict[str, list[ColumnSpec]],
    other_schema: dict[str, list[ColumnSpec]],
    pref_counts: dict[str, int],
    other_counts: dict[str, int],
    reference_schema: dict[str, list[ColumnSpec]],
    pref_overrides: dict[str, dict[str, str]],
    other_overrides: dict[str, dict[str, str]],
) -> list[TableMergeStats]:
    """Execute per-tool and per-table merges inside an open transaction.

    Args:
        merge_conn (duckdb.DuckDBPyConnection): Output connection with `pref` and `other` attached.
        pref_schema (dict[str, list[ColumnSpec]]): Inspected schema of the preferred database.
        other_schema (dict[str, list[ColumnSpec]]): Inspected schema of the other database.
        pref_counts (dict[str, int]): Pre-merge row counts for tables in the preferred database.
        other_counts (dict[str, int]): Pre-merge row counts for tables in the other database.
        reference_schema (dict[str, list[ColumnSpec]]): Canonical reference schema.
        pref_overrides (dict[str, dict[str, str]]): Preferred DB missing-column default overrides.
        other_overrides (dict[str, dict[str, str]]): Other DB missing-column default overrides.

    Returns:
        list[TableMergeStats]: Row-count and action statistics for each processed table.
    """
    stats: list[TableMergeStats] = []

    for tool_spec in TOOL_SPECS:
        pref_has_tool = any(table in pref_schema for table in tool_spec.tables)
        other_has_tool = any(table in other_schema for table in tool_spec.tables)
        if not pref_has_tool and not other_has_tool:
            continue

        for table_name in tool_spec.tables:
            has_pref = table_name in pref_schema
            has_other = table_name in other_schema
            if not has_pref and not has_other:
                continue

            pref_row_count = pref_counts.get(table_name)
            other_row_count = other_counts.get(table_name)

            if tool_spec.is_gemini:
                if has_pref:
                    _copy_table_rows(merge_conn, "pref", table_name, reference_schema, pref_overrides)
                    merged_count: int | None = _count_rows(merge_conn, table_name)
                    action = "preferred only (discarded other)" if has_other else "preferred only"
                else:
                    merged_count = None
                    action = "discarded (other only)"
            elif table_name == tool_spec.bookkeeping_table:
                if pref_has_tool:
                    if has_pref:
                        _copy_table_rows(merge_conn, "pref", table_name, reference_schema, pref_overrides)
                        action = (
                            "bookkeeping: preferred only (ignored other)"
                            if has_other
                            else "bookkeeping: preferred only"
                        )
                    else:
                        action = "bookkeeping: omitted (preferred has tool, no table)"
                else:
                    _copy_table_rows(merge_conn, "other", table_name, reference_schema, other_overrides)
                    action = "bookkeeping: fallback to other"
                merged_count = _count_rows(merge_conn, table_name)
            elif table_name in _IMMUTABLE_EVENT_PKS:
                _merge_immutable_event_table(
                    merge_conn,
                    table_name,
                    _IMMUTABLE_EVENT_PKS[table_name],
                    has_pref,
                    has_other,
                    reference_schema,
                    pref_overrides,
                    other_overrides,
                )
                merged_count = _count_rows(merge_conn, table_name)
                action = "merged (preferred wins conflicts)"
            elif table_name in _TIMESTAMP_UPSERT_TABLES:
                pk_col, ts_col = _TIMESTAMP_UPSERT_TABLES[table_name]
                _merge_timestamp_upsert_table(
                    merge_conn,
                    table_name,
                    pk_col,
                    ts_col,
                    has_pref,
                    has_other,
                    reference_schema,
                    pref_overrides,
                    other_overrides,
                )
                merged_count = _count_rows(merge_conn, table_name)
                action = f"merged (newer {ts_col}, preferred wins ties)"
            elif table_name == "antigravity_usage_events":
                _merge_antigravity_events_table(
                    merge_conn,
                    has_pref,
                    has_other,
                    reference_schema,
                    pref_overrides,
                    other_overrides,
                )
                merged_count = _count_rows(merge_conn, table_name)
                action = "merged (merge-preserving + dedupe cleanup)"
            else:
                raise SchemaDriftError(f"Unhandled table in merge registry: {table_name}")

            stats.append(
                TableMergeStats(
                    table_name=table_name,
                    preferred_rows=pref_row_count,
                    other_rows=other_row_count,
                    merged_rows=merged_count,
                    action=action,
                )
            )

    return stats


def merge_databases(
    preferred_db: Path,
    other_db: Path,
    output_db: Path,
    *,
    overwrite: bool = False,
    confirm_discard_gemini: Callable[[dict[str, int], dict[str, int]], bool] | None = None,
) -> MergeReport:
    """Merge two token usage DuckDB databases into a new output database file.

    Args:
        preferred_db (Path): Path to the preferred (primary) DuckDB database.
        other_db (Path): Path to the secondary DuckDB database.
        output_db (Path): Path where the merged DuckDB database will be written.
        overwrite (bool): Whether to replace `output_db` if it already exists.
        confirm_discard_gemini (Callable[[dict[str, int], dict[str, int]], bool] | None):
            Optional callback invoked when `other_db` contains Gemini tables. Receives
            `(preferred_gemini_counts, other_gemini_counts)` and returns True to proceed
            with discarding `other_db`'s Gemini tables or False to abort. If None,
            proceeds automatically without prompting.

    Returns:
        MergeReport: Structured summary of merged tables, warnings, and discarded Gemini tables.

    Raises:
        FileNotFoundError: If either input database does not exist.
        FileExistsError: If `output_db` exists and `overwrite` is False.
        ValueError: If paths collide or `output_db` is a directory.
        SchemaDriftError: If either input database has unsupported schema drift.
        MergeAbortedError: If `confirm_discard_gemini` returns False.
    """
    pref_path, other_path, out_path = _validate_paths(preferred_db, other_db, output_db, overwrite=overwrite)
    reference_schema = load_reference_schema()

    pref_sql = _sql_quote_path(pref_path)
    other_sql = _sql_quote_path(other_path)

    # Phase 1: Inspect schemas and row counts read-only before creating any output files.
    inspect_conn = duckdb.connect(":memory:")
    try:
        _ = inspect_conn.execute(f"ATTACH '{pref_sql}' AS pref (READ_ONLY)")
        _ = inspect_conn.execute(f"ATTACH '{other_sql}' AS other (READ_ONLY)")

        pref_schema = inspect_database_schema(inspect_conn, "pref")
        other_schema = inspect_database_schema(inspect_conn, "other")

        pref_overrides, pref_warnings = validate_schema("preferred", pref_schema, reference_schema)
        other_overrides, other_warnings = validate_schema("other", other_schema, reference_schema)
        warnings = pref_warnings + other_warnings

        pref_counts: dict[str, int] = {table: _count_rows(inspect_conn, f"pref.{table}") for table in pref_schema}
        other_counts: dict[str, int] = {table: _count_rows(inspect_conn, f"other.{table}") for table in other_schema}
    finally:
        inspect_conn.close()

    # Phase 2: Check Gemini exception before creating output_db.
    pref_gemini_counts = {table: pref_counts[table] for table in GEMINI_TABLES if table in pref_schema}
    other_gemini_counts = {table: other_counts[table] for table in GEMINI_TABLES if table in other_schema}
    if (
        other_gemini_counts
        and confirm_discard_gemini is not None
        and not confirm_discard_gemini(pref_gemini_counts, other_gemini_counts)
    ):
        raise MergeAbortedError("Merge aborted by user to avoid discarding Gemini tables in other database.")

    # Phase 3: Initialize schema for active tools in a staging sibling file.
    active_tools: list[_ToolSpec] = []
    for tool_spec in TOOL_SPECS:
        if tool_spec.is_gemini:
            if any(table in pref_schema for table in tool_spec.tables):
                active_tools.append(tool_spec)
        elif any(table in pref_schema or table in other_schema for table in tool_spec.tables):
            active_tools.append(tool_spec)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = _make_temp_path(out_path)

    try:
        for tool_spec in active_tools:
            repo = tool_spec.repo_cls(temp_path)
            try:
                repo.ensure_schema()
            finally:
                repo.close()

        merge_conn = duckdb.connect(str(temp_path))
        try:
            _ = merge_conn.execute(f"ATTACH '{pref_sql}' AS pref (READ_ONLY)")
            _ = merge_conn.execute(f"ATTACH '{other_sql}' AS other (READ_ONLY)")
            _ = merge_conn.execute("BEGIN TRANSACTION")
            try:
                stats = _merge_tables(
                    merge_conn=merge_conn,
                    pref_schema=pref_schema,
                    other_schema=other_schema,
                    pref_counts=pref_counts,
                    other_counts=other_counts,
                    reference_schema=reference_schema,
                    pref_overrides=pref_overrides,
                    other_overrides=other_overrides,
                )
            except Exception:
                _ = merge_conn.execute("ROLLBACK")
                raise
            else:
                _ = merge_conn.execute("COMMIT")
                _ = merge_conn.execute("CHECKPOINT")
        finally:
            merge_conn.close()

        _ = temp_path.replace(out_path)
        out_path.with_name(f"{out_path.name}.wal").unlink(missing_ok=True)
        temp_path.with_name(f"{temp_path.name}.wal").unlink(missing_ok=True)
    except Exception:
        _cleanup_duckdb_file(temp_path)
        raise

    return MergeReport(
        stats=stats,
        warnings=warnings,
        discarded_gemini_tables=other_gemini_counts,
    )


def render_report(report: MergeReport, console: Console) -> None:
    """Render warnings and a Rich summary table of the completed merge.

    Args:
        report (MergeReport): Completed merge report.
        console (Console): Rich console used for output.
    """
    if report.warnings:
        for warning in report.warnings:
            console.print(f"[yellow]Warning:[/yellow] {warning}")

    table = Table(title="Database Merge Summary")
    table.add_column("Table", style="cyan")
    table.add_column("Preferred Rows", justify="right")
    table.add_column("Other Rows", justify="right")
    table.add_column("Merged Rows", justify="right", style="green")
    table.add_column("Action")

    for row in report.stats:
        table.add_row(
            row.table_name,
            "-" if row.preferred_rows is None else str(row.preferred_rows),
            "-" if row.other_rows is None else str(row.other_rows),
            "-" if row.merged_rows is None else str(row.merged_rows),
            row.action,
        )

    console.print(table)


def _prompt_discard_gemini(
    console: Console,
    pref_counts: dict[str, int],
    other_counts: dict[str, int],
) -> bool:
    """Display Gemini table row counts and prompt the user before discarding other's Gemini tables.

    Args:
        console (Console): Rich console used for output.
        pref_counts (dict[str, int]): Row counts for Gemini tables in the preferred database.
        other_counts (dict[str, int]): Row counts for Gemini tables in the other database.

    Returns:
        bool: True if the user confirms discarding other_db's Gemini tables, False otherwise.
    """
    table = Table(title="Gemini Tables Detected in Other Database")
    table.add_column("Table", style="cyan")
    table.add_column("Preferred Rows", justify="right")
    table.add_column("Other Rows (Will Be Discarded)", justify="right", style="yellow")
    for table_name in GEMINI_TABLES:
        if table_name in pref_counts or table_name in other_counts:
            table.add_row(
                table_name,
                "-" if table_name not in pref_counts else str(pref_counts[table_name]),
                "-" if table_name not in other_counts else str(other_counts[table_name]),
            )
    console.print(table)
    return typer.confirm(
        "Other database contains Gemini tables that will be discarded. Continue?",
        default=False,
    )


@APP.command()
def main(
    preferred_db: Annotated[
        Path,
        typer.Argument(help="Path to the preferred (primary) DuckDB database."),
    ],
    other_db: Annotated[
        Path,
        typer.Argument(help="Path to the secondary DuckDB database to merge from."),
    ],
    output_db: Annotated[
        Path,
        typer.Argument(help="Path for the merged output DuckDB database."),
    ],
    overwrite: Annotated[
        bool,
        typer.Option("--overwrite", help="Allow replacing output_db if it already exists."),
    ] = False,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Automatically confirm discarding Gemini tables in other_db."),
    ] = False,
) -> None:
    """Merge two token usage DuckDB databases collected on different machines."""
    console = Console()
    console.print(Panel(MULTI_MACHINE_NOTICE, border_style="blue"))

    confirm_cb: Callable[[dict[str, int], dict[str, int]], bool] | None = (
        None if yes else (lambda pref_c, other_c: _prompt_discard_gemini(console, pref_c, other_c))
    )

    try:
        report = merge_databases(
            preferred_db=preferred_db,
            other_db=other_db,
            output_db=output_db,
            overwrite=overwrite,
            confirm_discard_gemini=confirm_cb,
        )
    except (FileNotFoundError, FileExistsError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    except SchemaDriftError as exc:
        console.print(f"[red]Schema drift error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    except MergeAbortedError as exc:
        console.print(f"[yellow]{exc}[/yellow]")
        raise typer.Exit(code=0) from exc

    render_report(report, console)
    console.print(f"[green]Merged database written to:[/green] {output_db.expanduser().resolve()}")


if __name__ == "__main__":
    APP()
