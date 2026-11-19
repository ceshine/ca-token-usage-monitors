"""DuckDB repository for AntiGravity token usage persistence."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from coding_agent_usage_monitors.common.database import parse_db_timestamp

from .dedupe import SOURCE_PRIORITY
from .schemas import UsageEventRow, IngestionFileState

LOGGER = logging.getLogger(__name__)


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


def _collect_superseded_keys(events: list[UsageEventRow]) -> list[str]:
    """Collect lower-precedence event keys superseded by promoted canonical rows in a batch.

    Args:
        events (list[UsageEventRow]): Canonical rows being persisted authoritatively.

    Returns:
        list[str]: Sorted list of superseded lower-precedence event_key strings not present in events.
    """
    canonical_keys = {event.event_key for event in events}
    superseded: set[str] = set()

    for event in events:
        candidates: list[str] = []
        if event.event_key.startswith("response:"):
            if event.provider_assigned_message_id and event.provider_assigned_message_id.strip():
                candidates.append(f"provider:{event.provider_assigned_message_id}")
            if event.message_id and event.message_id.strip():
                candidates.append(f"message:{event.message_id}")
        elif event.event_key.startswith("provider:") and event.message_id and event.message_id.strip():
            candidates.append(f"message:{event.message_id}")

        for candidate in candidates:
            if candidate not in canonical_keys:
                superseded.add(candidate)

    return sorted(superseded)


_INSERT_EVENTS_UNNEST_PREFIX: str = """
INSERT INTO antigravity_usage_events (
    event_key,
    discovery_source,
    session_id,
    event_timestamp,
    model_code,
    model_id,
    provider_id,
    input_tokens,
    output_tokens,
    reasoning_tokens,
    total_output_tokens,
    cache_creation_tokens,
    cache_read_tokens,
    total_tokens,
    response_id,
    provider_assigned_message_id,
    message_id
)
SELECT
    UNNEST($1::VARCHAR[]),
    UNNEST($2::VARCHAR[]),
    UNNEST($3::VARCHAR[]),
    UNNEST($4::TIMESTAMPTZ[]),
    UNNEST($5::VARCHAR[]),
    UNNEST($6::BIGINT[]),
    UNNEST($7::BIGINT[]),
    UNNEST($8::BIGINT[]),
    UNNEST($9::BIGINT[]),
    UNNEST($10::BIGINT[]),
    UNNEST($11::BIGINT[]),
    UNNEST($12::BIGINT[]),
    UNNEST($13::BIGINT[]),
    UNNEST($14::BIGINT[]),
    UNNEST($15::VARCHAR[]),
    UNNEST($16::VARCHAR[]),
    UNNEST($17::VARCHAR[])
"""


def _build_merge_upsert_events_sql() -> str:
    """Build the vectorized merge-preserving upsert SQL for incremental runs.

    Returns:
        str: Parameterized SQL statement using UNNEST and merge-preserving ON CONFLICT DO UPDATE.
    """
    existing_prio = _source_priority_sql("antigravity_usage_events.discovery_source")
    excluded_prio = _source_priority_sql("EXCLUDED.discovery_source")
    return f"""{_INSERT_EVENTS_UNNEST_PREFIX}
ON CONFLICT (event_key) DO UPDATE SET
    discovery_source = CASE
        WHEN ({excluded_prio}) <= ({existing_prio}) THEN EXCLUDED.discovery_source
        ELSE antigravity_usage_events.discovery_source
    END,
    session_id = CASE
        WHEN ({excluded_prio}) <= ({existing_prio}) THEN EXCLUDED.session_id
        ELSE antigravity_usage_events.session_id
    END,
    event_timestamp = COALESCE(
        LEAST(antigravity_usage_events.event_timestamp, EXCLUDED.event_timestamp),
        EXCLUDED.event_timestamp,
        antigravity_usage_events.event_timestamp
    ),
    model_code = CASE
        WHEN EXCLUDED.model_code <> 'gemini-internal-model' THEN EXCLUDED.model_code
        ELSE antigravity_usage_events.model_code
    END,
    model_id = CASE
        WHEN EXCLUDED.model_code = 'gemini-internal-model'
            AND antigravity_usage_events.model_code <> 'gemini-internal-model'
            THEN COALESCE(antigravity_usage_events.model_id, EXCLUDED.model_id)
        ELSE COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id)
    END,
    provider_id = COALESCE(EXCLUDED.provider_id, antigravity_usage_events.provider_id),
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
    response_id = COALESCE(EXCLUDED.response_id, antigravity_usage_events.response_id),
    provider_assigned_message_id = COALESCE(
        EXCLUDED.provider_assigned_message_id,
        antigravity_usage_events.provider_assigned_message_id
    ),
    message_id = COALESCE(EXCLUDED.message_id, antigravity_usage_events.message_id),
    ingested_at = NOW();
    """


_AUTHORITATIVE_UPSERT_EVENTS_SQL: str = f"""{_INSERT_EVENTS_UNNEST_PREFIX}
ON CONFLICT (event_key) DO UPDATE SET
    discovery_source = EXCLUDED.discovery_source,
    session_id = EXCLUDED.session_id,
    event_timestamp = EXCLUDED.event_timestamp,
    model_code = EXCLUDED.model_code,
    model_id = COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id),
    provider_id = EXCLUDED.provider_id,
    input_tokens = EXCLUDED.input_tokens,
    output_tokens = EXCLUDED.output_tokens,
    reasoning_tokens = EXCLUDED.reasoning_tokens,
    total_output_tokens = EXCLUDED.total_output_tokens,
    cache_creation_tokens = EXCLUDED.cache_creation_tokens,
    cache_read_tokens = EXCLUDED.cache_read_tokens,
    total_tokens = EXCLUDED.total_tokens,
    response_id = EXCLUDED.response_id,
    provider_assigned_message_id = EXCLUDED.provider_assigned_message_id,
    message_id = EXCLUDED.message_id,
    ingested_at = NOW();
"""

_MERGE_UPSERT_EVENTS_SQL: str = _build_merge_upsert_events_sql()

_UPSERT_FILE_STATES_SQL: str = """
INSERT INTO antigravity_ingestion_files (
    database_path,
    discovery_source,
    file_size_bytes,
    file_mtime,
    wal_size_bytes,
    wal_mtime
)
SELECT
    UNNEST($1::VARCHAR[]),
    UNNEST($2::VARCHAR[]),
    UNNEST($3::BIGINT[]),
    UNNEST($4::TIMESTAMPTZ[]),
    UNNEST($5::BIGINT[]),
    UNNEST($6::TIMESTAMPTZ[])
ON CONFLICT (database_path) DO UPDATE SET
    discovery_source = EXCLUDED.discovery_source,
    file_size_bytes = EXCLUDED.file_size_bytes,
    file_mtime = EXCLUDED.file_mtime,
    wal_size_bytes = EXCLUDED.wal_size_bytes,
    wal_mtime = EXCLUDED.wal_mtime,
    ingested_at = NOW();
"""


class IngestionRepository:
    """DuckDB repository for AntiGravity token usage canonical events and file bookkeeping."""

    def __init__(self, database_path: Path | str | duckdb.DuckDBPyConnection) -> None:
        """Initialize IngestionRepository.

        Args:
            database_path (Path | str | duckdb.DuckDBPyConnection): DuckDB file path or connection.
        """
        if isinstance(database_path, duckdb.DuckDBPyConnection):
            self._connection: duckdb.DuckDBPyConnection = database_path
            self._owned_connection: bool = False
        else:
            self._connection = duckdb.connect(str(database_path))
            self._owned_connection = True

    def close(self) -> None:
        """Close the underlying DuckDB connection if owned."""
        if self._owned_connection:
            self._connection.close()

    def ensure_schema(self) -> None:
        """Create AntiGravity ingestion tables if missing and ensure schema migrations."""
        self._connection.execute(
            """
CREATE TABLE IF NOT EXISTS antigravity_usage_events (
    event_key VARCHAR PRIMARY KEY,
    discovery_source VARCHAR NOT NULL,
    session_id VARCHAR NOT NULL,
    event_timestamp TIMESTAMPTZ,
    model_code VARCHAR NOT NULL,
    model_id BIGINT,
    provider_id BIGINT,
    input_tokens BIGINT NOT NULL,
    output_tokens BIGINT NOT NULL,
    reasoning_tokens BIGINT NOT NULL,
    total_output_tokens BIGINT NOT NULL,
    cache_creation_tokens BIGINT NOT NULL,
    cache_read_tokens BIGINT NOT NULL,
    total_tokens BIGINT NOT NULL,
    response_id VARCHAR,
    provider_assigned_message_id VARCHAR,
    message_id VARCHAR,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
            """
        )
        self._connection.execute("ALTER TABLE antigravity_usage_events ADD COLUMN IF NOT EXISTS model_id BIGINT;")
        self._connection.execute(
            """
CREATE TABLE IF NOT EXISTS antigravity_ingestion_files (
    database_path VARCHAR PRIMARY KEY,
    discovery_source VARCHAR NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    file_mtime TIMESTAMPTZ NOT NULL,
    wal_size_bytes BIGINT,
    wal_mtime TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
            """
        )

    def get_all_file_states(self) -> dict[str, IngestionFileState]:
        """Fetch all tracked AntiGravity source database file states in one query.

        Returns:
            dict[str, IngestionFileState]: Mapping of canonical database path to stored file state.
        """
        rows = self._connection.execute(
            """
SELECT
    database_path,
    discovery_source,
    file_size_bytes,
    CAST(file_mtime AS VARCHAR),
    wal_size_bytes,
    CAST(wal_mtime AS VARCHAR)
FROM antigravity_ingestion_files;
            """
        ).fetchall()

        file_states: dict[str, IngestionFileState] = {}
        for row in rows:
            file_mtime = parse_db_timestamp(row[3])
            if file_mtime is None:
                continue
            wal_size_bytes = int(row[4]) if row[4] is not None else None
            wal_mtime = parse_db_timestamp(row[5]) if row[5] is not None else None
            database_path = str(row[0])
            file_states[database_path] = IngestionFileState(
                database_path=database_path,
                discovery_source=str(row[1]),
                file_size_bytes=int(row[2]),
                file_mtime=file_mtime,
                wal_size_bytes=wal_size_bytes,
                wal_mtime=wal_mtime,
            )
        return file_states

    def persist_ingestion_batch(
        self,
        events: list[UsageEventRow],
        file_states: list[IngestionFileState],
        *,
        merge_on_conflict: bool = True,
    ) -> None:
        """Persist canonical events and updated file states atomically in one transaction.

        Args:
            events (list[UsageEventRow]): Deduplicated canonical events to persist.
            file_states (list[IngestionFileState]): Pre-parse file states for all parsed databases.
            merge_on_conflict (bool, optional): When True, merge conflicting rows with existing rows
                (incremental mode). When False, clean up superseded lower-precedence keys and
                authoritatively overwrite conflicting rows (full-refresh mode). Defaults to True.
        """
        self.ensure_schema()
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._upsert_events_in_tx(events, merge_on_conflict=merge_on_conflict)
            self._upsert_file_states_in_tx(file_states)
            self._connection.execute("COMMIT")
        except Exception:
            self._connection.execute("ROLLBACK")
            raise

    def update_all_events(self, events: list[UsageEventRow], *, merge_on_conflict: bool = False) -> None:
        """Upsert canonical events into DuckDB in a single transaction.

        Args:
            events (list[UsageEventRow]): Deduplicated canonical events to persist.
            merge_on_conflict (bool, optional): When True, use merge-preserving conflict semantics.
                When False, perform superseded-key cleanup and authoritative overwrite. Defaults to False.
        """
        self.persist_ingestion_batch(events=events, file_states=[], merge_on_conflict=merge_on_conflict)

    def _upsert_events_in_tx(self, events: list[UsageEventRow], *, merge_on_conflict: bool) -> None:
        """Execute vectorized event upsert (and optional superseded-key cleanup) inside an active transaction.

        Args:
            events (list[UsageEventRow]): Deduplicated canonical events to persist.
            merge_on_conflict (bool): Whether to apply incremental merge-preserving conflict updates.
        """
        if not events:
            return

        if not merge_on_conflict:
            superseded_keys = _collect_superseded_keys(events)
            if superseded_keys:
                self._connection.execute(
                    "DELETE FROM antigravity_usage_events WHERE event_key IN (SELECT UNNEST($1::VARCHAR[]));",
                    [superseded_keys],
                )

        sql = _MERGE_UPSERT_EVENTS_SQL if merge_on_conflict else _AUTHORITATIVE_UPSERT_EVENTS_SQL
        self._connection.execute(
            sql,
            [
                [e.event_key for e in events],
                [e.discovery_source for e in events],
                [e.session_id for e in events],
                [e.event_timestamp for e in events],
                [e.model_code for e in events],
                [e.model_id for e in events],
                [e.provider_id for e in events],
                [e.input_tokens for e in events],
                [e.output_tokens for e in events],
                [e.reasoning_tokens for e in events],
                [e.total_output_tokens for e in events],
                [e.cache_creation_tokens for e in events],
                [e.cache_read_tokens for e in events],
                [e.total_tokens for e in events],
                [e.response_id for e in events],
                [e.provider_assigned_message_id for e in events],
                [e.message_id for e in events],
            ],
        )

    def _upsert_file_states_in_tx(self, file_states: list[IngestionFileState]) -> None:
        """Execute vectorized file-state upsert inside an active transaction.

        Args:
            file_states (list[IngestionFileState]): File states to upsert into antigravity_ingestion_files.
        """
        if not file_states:
            return

        self._connection.execute(
            _UPSERT_FILE_STATES_SQL,
            [
                [s.database_path for s in file_states],
                [s.discovery_source for s in file_states],
                [s.file_size_bytes for s in file_states],
                [s.file_mtime for s in file_states],
                [s.wal_size_bytes for s in file_states],
                [s.wal_mtime for s in file_states],
            ],
        )
