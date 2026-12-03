# DuckDB Token Usage Database Merging Script Plan (2026-12-03)

## Objective

Create a standalone CLI script ([scripts/merge_dbs.py](../scripts/merge_dbs.py)) to merge two token usage DuckDB databases collected on **different machines** into a fresh output DuckDB file without mutating either input database.

Key goals:
1. **Safe, non-destructive merge**: Attach both input databases `READ_ONLY`, write into a temporary sibling file, and atomically move it to the target output path only after all merges succeed.
2. **Tool-aware conflict semantics**: Respect each monitor's primary keys, mutability, and deduplication invariants across Codex, Claude Code, Pi, OpenCode, and AntiGravity.
3. **Preferred-side file bookkeeping**: Keep file bookkeeping tables (`*_ingestion_files`) exclusively from the user-designated preferred database, falling back to the secondary database only when the preferred database has no tables for a given tool.
4. **Gemini CLI exception**: Since Gemini CLI is no longer used, keep Gemini tables only from the preferred database; if the secondary database also contains Gemini tables, stop and require explicit user confirmation before discarding them.
5. **Strict schema drift detection**: Losslessly upgrade known historical schema migrations on read with a warning, and fail fast before writing anything on unknown tables, extra columns, missing required columns, or type mismatches.

## Non-Goals

- **Same-machine backup reconciliation**: The tool explicitly targets databases from *different machines* and prints a notice stating this at startup. It does not attempt to reconcile conflicting local file bookkeeping paths or remap Gemini `project_id`s across backups of the same machine.
- **Merging Gemini tables**: Gemini tables are never merged across databases.
- **In-place mutation**: Neither input database is modified.

## CLI Interface (`scripts/merge_dbs.py`)

Built with `typer` and `rich` (matching [scripts/compact_db.py](../scripts/compact_db.py) and project standards):

```bash
uv run python scripts/merge_dbs.py <preferred_db> <other_db> <output_db> [--overwrite] [--yes]
```

### Arguments & Options

- `preferred_db: Path` — Path to the preferred (primary) DuckDB database. Its file bookkeeping tables, Gemini tables, and tie-breaking precedence are preserved.
- `other_db: Path` — Path to the secondary DuckDB database to merge from.
- `output_db: Path` — Path for the merged output DuckDB database.
- `--overwrite` (`bool`, default `False`) — Allow replacing `output_db` if it already exists.
- `--yes` / `-y` (`bool`, default `False`) — Automatically confirm discarding Gemini tables in `other_db` without prompting (for non-interactive runs).

### Pre-flight Validation & Startup Notice

1. Print a prominent notice at startup:
   > Note: This merge tool is designed for combining token usage databases from **different machines**. File bookkeeping tables and Gemini tables are kept from the preferred database only.
2. Validate paths:
   - `preferred_db` and `other_db` must exist and be regular files.
   - `preferred_db.resolve() != other_db.resolve()`.
   - `output_db.resolve()` must not equal either `preferred_db.resolve()` or `other_db.resolve()`.
   - If `output_db.exists()` and not `--overwrite`, fail fast with a `typer.BadParameter` error.

## Table Registry & Per-Tool Merge Rules

The codebase defines **15 tables across 6 tools**. All schema creation in the output DB delegates to each tool's existing `IngestionRepository.ensure_schema()` method so DDL, constraints, and indexes never drift from the application code.

| Tool | Table | Primary Key | Merge Strategy |
| :--- | :--- | :--- | :--- |
| **Codex** | `codex_session_metadata` | `session_id` | Merge; on conflict keep row with newer `ingested_at` (preferred wins ties) |
| **Codex** | `codex_session_details` | `(session_id, total_tokens_cumulative)` | Merge; insert preferred then other with `ON CONFLICT DO NOTHING` |
| **Codex** | `codex_ingestion_files` | `session_file_path` | Bookkeeping: preferred only (fallback to other only if preferred has no Codex tables) |
| **Claude Code** | `claude_session_metadata` | `session_id` | Merge; on conflict keep row with newer `ingested_at` (preferred wins ties) |
| **Claude Code** | `claude_usage_events` | `(session_id, message_id, request_id)` | Merge; insert preferred then other with `ON CONFLICT DO NOTHING` |
| **Claude Code** | `claude_ingestion_files` | `session_file_path` | Bookkeeping: preferred only (fallback to other only if preferred has no Claude tables) |
| **Pi** | `pi_session_metadata` | `session_id` | Merge; on conflict keep row with newer `ingested_at` (preferred wins ties) |
| **Pi** | `pi_usage_events` | `(session_id, message_id)` | Merge; insert preferred then other with `ON CONFLICT DO NOTHING` |
| **Pi** | `pi_ingestion_files` | `session_file_path` | Bookkeeping: preferred only (fallback to other only if preferred has no Pi tables) |
| **OpenCode** | `opencode_sessions` | `session_id` | Merge; on conflict keep row with newer `updated_at` (preferred wins ties) |
| **OpenCode** | `opencode_message_usage` | `message_id` | Merge; on conflict keep row with higher `source_time_updated_ms` (preferred wins ties) |
| **AntiGravity** | `antigravity_usage_events` | `event_key` | Merge; insert preferred then upsert other with merge-preserving SQL + superseded-key cleanup |
| **AntiGravity** | `antigravity_ingestion_files` | `database_path` | Bookkeeping: preferred only (fallback to other only if preferred has no AntiGravity tables) |
| **Gemini** | `gemini_ingestion_sources` | `project_id` (`UNIQUE(jsonl_file_path)`) | **Exception**: preferred only (never merged; confirm if present in other) |
| **Gemini** | `gemini_usage_events` | `(project_id, event_timestamp, model_code)` | **Exception**: preferred only (never merged; confirm if present in other) |

### Detailed Conflict Rules

1. **Metadata tables (`codex_session_metadata`, `claude_session_metadata`, `pi_session_metadata`, `opencode_sessions`)**:
   - Insert all rows from `preferred_db` first.
   - Insert rows from `other_db` using `ON CONFLICT (session_id) DO UPDATE SET ... WHERE EXCLUDED.<ts_col> > target.<ts_col>` (using `ingested_at` for Codex/Claude/Pi and `updated_at` for OpenCode). Because of strict `>`, ties preserve the preferred DB's row.
2. **OpenCode mutable message usage (`opencode_message_usage`)**:
   - Insert all rows from `preferred_db` first.
   - Insert rows from `other_db` using `ON CONFLICT (message_id) DO UPDATE SET ... WHERE EXCLUDED.source_time_updated_ms > target.source_time_updated_ms`.
3. **AntiGravity usage events (`antigravity_usage_events`)**:
   - Insert all rows from `preferred_db` first.
   - Insert rows from `other_db` using the same merge-preserving `ON CONFLICT (event_key) DO UPDATE` rules as `antigravity_token_usage.ingestion.repository._build_merge_upsert_events_sql()`:
     - `discovery_source` and `session_id`: keep higher priority from `dedupe.SOURCE_PRIORITY` (tie keeps existing/preferred, i.e., `<` instead of `<=` so preferred wins ties).
     - `event_timestamp`: earliest non-null via `COALESCE(LEAST(existing, EXCLUDED), EXCLUDED, existing)`.
     - `model_code` and `model_id`: prefer non-`'gemini-internal-model'` codes and non-null `model_id`.
     - `provider_id`, `response_id`, `provider_assigned_message_id`, `message_id`: `COALESCE(existing, EXCLUDED)` (preferred non-null wins, filling nulls from other).
     - Token counters (`input_tokens`, `output_tokens`, `reasoning_tokens`, `total_output_tokens`, `cache_creation_tokens`, `cache_read_tokens`): `GREATEST(existing, EXCLUDED)`.
     - `total_tokens`: recomputed from the merged `GREATEST(...)` token counters.
     - `ingested_at`: `GREATEST(existing.ingested_at, EXCLUDED.ingested_at)`.
   - **Superseded-key cleanup pass**: After both sides are inserted, run a SQL `DELETE` removing any lower-precedence `provider:<id>` or `message:<id>` rows whose IDs are already represented by a promoted `response:<id>` (or `provider:<id>`) row in the merged table.
4. **Bookkeeping fallback rule (`*_ingestion_files`)**:
   - For each tool that has a bookkeeping table (Codex, Claude, Pi, AntiGravity):
     - If `preferred_db` contains **any** table for that tool, copy only `preferred_db`'s bookkeeping table (if present) and ignore `other_db`'s bookkeeping table.
     - Only if `preferred_db` has **no** tables for that tool, copy `other_db`'s bookkeeping table (if present).
5. **Gemini exception**:
   - Check whether `other_db` contains `gemini_ingestion_sources` or `gemini_usage_events`.
   - If either exists in `other_db`:
     - Display row counts for Gemini tables in both `preferred_db` and `other_db`.
     - Prompt via `typer.confirm("Other database contains Gemini tables that will be discarded. Continue?", default=False)` (skipped only when `--yes` is passed).
     - If the user declines, exit cleanly without creating `output_db`.
   - Copy Gemini tables from `preferred_db` only (if present in `preferred_db`).

## Schema Drift Detection & Handling

Before creating or writing `output_db`, inspect the `main` schema of both attached read-only input DBs against a reference schema generated by calling `ensure_schema()` on all 6 `IngestionRepository` classes (using a temporary DuckDB file initialized sequentially and closed per repository, since 5 of the 6 repositories open their own DuckDB connection):

1. **Unknown tables** → **Fail fast**.
   - Any table in `pref` or `other` not in the 15 known tables raises an error listing the database and unknown table names.
2. **Extra/unknown columns** → **Fail fast**.
   - Any column in a known table that does not exist in the reference schema raises an error (prevents silently dropping columns from a newer DB version).
3. **Column type mismatches** → **Fail fast**.
   - Compare DuckDB `data_type` from `information_schema.columns` against the reference schema; any mismatch raises an error showing table, column, expected type, and actual type.
4. **Missing columns**:
   - Check against an explicit `KNOWN_MIGRATION_DEFAULTS` registry:
     - `("pi_usage_events", "source_type")`: `"'message'"`
     - `("antigravity_usage_events", "model_id")`: `"CAST(NULL AS BIGINT)"`
   - If the missing column is in `KNOWN_MIGRATION_DEFAULTS`: log a clear warning (identifying the DB, table, column, and default applied) and project the default expression in the `SELECT` clause.
   - Any other missing column → **Fail fast**.
5. **Explicit column projections**:
   - Never use `SELECT *`. Always build explicit column lists from the reference schema so column ordering differences between databases are handled safely.

## Execution Architecture

Organize `scripts/merge_dbs.py` into small, testable units (avoiding premature abstractions while keeping business logic decoupled from CLI I/O):

- **Data structures (frozen dataclasses)**:
  - `ColumnSpec(name: str, data_type: str)`
  - `TableMergeStats(table_name: str, preferred_rows: int | None, other_rows: int | None, merged_rows: int | None, action: str)`
  - `MergeReport(stats: list[TableMergeStats], warnings: list[str], discarded_gemini_tables: dict[str, int])`
- **Core functions**:
  - `load_reference_schema() -> dict[str, list[ColumnSpec]]` — Creates a temporary DuckDB file, sequentially initializes each of the 6 repositories' `ensure_schema()` (closing each repository before opening the next), and reads `information_schema.columns` from the combined schema.
  - `inspect_database_schema(conn, catalog: str) -> dict[str, list[ColumnSpec]]` — Reads tables and columns from an attached catalog.
  - `validate_schema(db_label: str, actual: dict[str, list[ColumnSpec]], reference: dict[str, list[ColumnSpec]]) -> tuple[dict[str, dict[str, str]], list[str]]` — Validates against drift, returning per-table missing-column default overrides and warnings, or raising `SchemaDriftError`.
  - `merge_databases(preferred_db: Path, other_db: Path, output_db: Path, *, overwrite: bool = False, confirm_discard_gemini: Callable[[dict[str, int], dict[str, int]], bool] | None = None) -> MergeReport` — Orchestrates attach, schema validation, optional Gemini confirmation callback, temp-file creation, sequential schema initialization for active tools (closing each repository before opening the merge connection), transactional merge, atomic rename, and summary report generation.
  - `render_report(report: MergeReport, console: Console) -> None` — Prints warnings and a Rich summary table of row counts and actions.
  - `main(...)` — Typer CLI entrypoint that prints the multi-machine notice, wires interactive `typer.confirm` (or `--yes`), invokes `merge_databases`, and renders the report.

## Testing Plan (`tests/scripts/test_merge_dbs.py`)

Write comprehensive unit and integration tests using `pytest`, `tmp_path`, and real DuckDB files created via the existing `IngestionRepository` classes:

1. **Happy-path multi-machine merge**:
   - Disjoint sessions/events across Codex, Claude, Pi, OpenCode, and AntiGravity merge into `output_db` with exact expected row counts and values; neither input DB is modified.
2. **Conflict resolution per tool**:
   - Codex / Claude / Pi immutable event duplicates keep preferred row (`DO NOTHING`).
   - Session metadata (`codex`, `claude`, `pi`, `opencode`) keeps the row with newer `ingested_at` / `updated_at`, and preferred wins ties.
   - OpenCode `opencode_message_usage` keeps the row with higher `source_time_updated_ms`, and preferred wins ties.
   - AntiGravity `antigravity_usage_events` merges conflicting `event_key` rows (`GREATEST` token counters, recomputed `total_tokens`, `SOURCE_PRIORITY`, non-default `model_code`, `COALESCE` IDs) and removes superseded lower-precedence keys (`message:<id>` superseded by `response:<id>` from the other DB).
3. **File bookkeeping behavior**:
   - When both DBs have a tool's tables, only preferred DB's `*_ingestion_files` rows appear in output.
   - When preferred DB lacks a tool completely, `other_db`'s `*_ingestion_files` rows are copied as fallback.
4. **Gemini exception**:
   - Preferred has Gemini tables, other does not → copied without prompting.
   - Other has Gemini tables (both when preferred also has them and when preferred does not) → confirmation callback is invoked with row counts; returning `False` aborts without creating `output_db`; returning `True` discards `other_db`'s Gemini tables and keeps only `preferred_db`'s.
   - CLI `--yes` bypasses the prompt.
5. **Schema drift detection**:
   - Older DB missing `pi_usage_events.source_type` → merges cleanly with warning and `'message'` default.
   - Older DB missing `antigravity_usage_events.model_id` → merges cleanly with warning and `NULL` default.
   - Unknown table in either DB → raises `SchemaDriftError` before creating `output_db`.
   - Extra unknown column in either DB → raises `SchemaDriftError`.
   - Missing required column → raises `SchemaDriftError`.
   - Column type mismatch → raises `SchemaDriftError`.
6. **CLI & file safety**:
   - Existing `output_db` without `--overwrite` fails; with `--overwrite` replaces cleanly.
   - Same file passed for both inputs or output matching an input fails fast.
   - Startup message mentions merging databases from different machines.

## Verification

After implementation, run:
- `uv run pytest tests/scripts/test_merge_dbs.py`
- `uv run pytest`
- `uv run --frozen ruff check .`
- `uv run --frozen ruff format --check .`
- `uv run basedpyright scripts/merge_dbs.py tests/scripts/test_merge_dbs.py`
