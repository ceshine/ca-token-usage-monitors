# AntiGravity Incremental Ingestion & Vectorized Upsert Plan (2026-11-19)

## Objective

Eliminate two major performance bottlenecks in AntiGravity token usage ingestion while preserving cross-database deduplication invariants and aligning with the existing Claude, Codex, and Pi trackers:

1. **Per-database incremental ingestion via DuckDB file bookkeeping (`antigravity_ingestion_files`)**: Avoid re-opening, querying, and pure-Python protobuf decoding unchanged historical SQLite `.db` files on every run. Track both the `.db` file and its optional SQLite `-wal` sidecar so WAL-mode writes are never missed, and expose a `--full-refresh` CLI flag (matching `pi` and `opencode`) for full recomputation.
2. **Vectorized bulk DuckDB upserts**: Replace row-by-row `executemany("INSERT ... ON CONFLICT DO UPDATE ...")` in `IngestionRepository` with a single vectorized `INSERT ... SELECT UNNEST(...) ON CONFLICT DO UPDATE` statement. Local benchmarking showed `executemany` takes ~2.64 s per 1,000 rows vs ~0.01 s (~275× faster) for a vectorized `UNNEST` upsert.
3. **Merge-preserving incremental conflict handling & superseded-key cleanup**: Ensure incremental upserts from changed `.db` files preserve cross-database deduplication invariants (maximum token counters, higher-priority `discovery_source`, non-default `model_code`, non-null IDs, earliest non-null timestamp) without requiring unchanged `.db` files to be re-parsed, and clean up superseded lower-precedence `event_key` rows on `--full-refresh`.

## Non-Goals

- **Per-row incremental checkpoints inside a single `.db` file**: `parse_database()` propagates `last_resolved_gen_model` / `last_resolved_gen_model_id` sequentially across `gen_metadata` rows and into `steps`, uses `trajectory_metadata_blob` as fallback, and deduplicates `gen_metadata` ↔ `steps` together. Re-parsing the 1–3 active `.db` files that actually changed is already fast and avoids fragile row-cursor bugs.
- **Replacing the pure-Python protobuf parser**: Skipping unchanged `.db` files reduces protobuf parsing to only changed conversations, making protobuf decoding negligible in steady state.

## Planned Changes

### 1. Schemas (`src/coding_agent_usage_monitors/antigravity_token_usage/ingestion/schemas.py`)

- Add frozen dataclass `IngestionFileState`:
  ```python
  @dataclass(frozen=True)
  class IngestionFileState:
      """Tracked filesystem metadata for an ingested AntiGravity SQLite database."""

      database_path: str
      discovery_source: str
      file_size_bytes: int
      file_mtime: datetime
      wal_size_bytes: int | None = None
      wal_mtime: datetime | None = None
  ```
- Extend `IngestionCounters` with `databases_skipped_unchanged: int = 0` (placed right after `databases_discovered`).
- Re-export `IngestionFileState` in `src/coding_agent_usage_monitors/antigravity_token_usage/ingestion/__init__.py` alongside the other ingestion schema dataclasses.

### 2. Repository (`src/coding_agent_usage_monitors/antigravity_token_usage/ingestion/repository.py`)

- **Schema (`ensure_schema()`)**:
  - Keep `antigravity_usage_events` creation and `ALTER TABLE antigravity_usage_events ADD COLUMN IF NOT EXISTS model_id BIGINT;`.
  - Add `antigravity_ingestion_files` mirroring `claude_ingestion_files`, `codex_ingestion_files`, and `pi_ingestion_files`, extended with `discovery_source` and SQLite WAL sidecar metadata:
    ```sql
    CREATE TABLE IF NOT EXISTS antigravity_ingestion_files (
        database_path VARCHAR PRIMARY KEY,
        discovery_source VARCHAR NOT NULL,
        file_size_bytes BIGINT NOT NULL,
        file_mtime TIMESTAMPTZ NOT NULL,
        wal_size_bytes BIGINT,
        wal_mtime TIMESTAMPTZ,
        ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    ```
- **File-state reads (`get_all_file_states() -> dict[str, IngestionFileState]`)**:
  - Fetch all tracked rows in a single `SELECT` query, casting `file_mtime` and `wal_mtime` to `VARCHAR` and parsing with `coding_agent_usage_monitors.common.database.parse_db_timestamp` (consistent with `claude`, `codex`, and `pi`, and avoiding DuckDB's `pytz` requirement on direct `TIMESTAMPTZ` conversion).
- **Vectorized event upsert (`_upsert_events_in_tx(events: list[UsageEventRow], *, merge_on_conflict: bool)`)**:
  - Replace `executemany` with a single parameterized `INSERT INTO antigravity_usage_events (...) SELECT UNNEST($1::VARCHAR[]), ... ON CONFLICT (event_key) DO UPDATE SET ...`.
  - Support two conflict modes:
    - **`merge_on_conflict=True` (incremental default)**:
      - `discovery_source` & `session_id`: keep whichever of existing vs `EXCLUDED` has higher priority using a SQL `CASE` expression dynamically constructed from `dedupe.SOURCE_PRIORITY` (`default`=1, `cli`=2, `ide`=3, `acp`=4, `backup`=5, `config`=6, `env`=7, else 999) so the mapping cannot drift; ties take `EXCLUDED`.
      - `event_timestamp`: `COALESCE(LEAST(antigravity_usage_events.event_timestamp, EXCLUDED.event_timestamp), EXCLUDED.event_timestamp, antigravity_usage_events.event_timestamp)` (see Bounded Incremental Trade-Offs below regarding `timestamp_rank`).
      - `model_code`: prefer non-default (`!= 'gemini-internal-model'`), taking `EXCLUDED.model_code` when it is non-default and otherwise keeping existing `model_code`.
      - `model_id`: when `EXCLUDED.model_code = 'gemini-internal-model'` and existing `model_code != 'gemini-internal-model'`, prefer existing `COALESCE(antigravity_usage_events.model_id, EXCLUDED.model_id)`; otherwise `COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id)`.
      - `provider_id`, `response_id`, `provider_assigned_message_id`, `message_id`: `COALESCE(EXCLUDED.<col>, antigravity_usage_events.<col>)`.
      - Token counters (`input_tokens`, `output_tokens`, `reasoning_tokens`, `total_output_tokens`, `cache_creation_tokens`, `cache_read_tokens`): `GREATEST(antigravity_usage_events.<col>, EXCLUDED.<col>)`.
      - `total_tokens`: recomputed from the merged `GREATEST(...)` values of `input_tokens + cache_creation_tokens + cache_read_tokens + total_output_tokens`.
      - `ingested_at = NOW()`.
    - **`merge_on_conflict=False` (`--full-refresh` authoritative mode & backwards-compatible `update_all_events`)**:
      - Before upserting, perform **superseded-key cleanup** within the same transaction: for every canonical row in the batch whose `event_key` is a higher-precedence key (`response:<id>` or `provider:<id>`), collect any lower-precedence identity keys it carries (`provider:<provider_assigned_message_id>` and/or `message:<message_id>`) that differ from all canonical `event_key`s in the batch, and run a single vectorized `DELETE FROM antigravity_usage_events WHERE event_key IN (SELECT UNNEST($1::VARCHAR[]))`. This removes any orphaned lower-precedence rows from prior cross-DB incremental runs while leaving unrelated historical rows intact.
      - Overwrite conflicting rows with freshly globally-deduplicated `EXCLUDED.*` values while preserving existing non-null `model_id` via `COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id)` and setting `ingested_at = NOW()`.
- **Vectorized file-state upsert (`_upsert_file_states_in_tx(file_states: list[IngestionFileState])`)**:
  - Single vectorized `INSERT INTO antigravity_ingestion_files (...) SELECT UNNEST(...) ON CONFLICT (database_path) DO UPDATE SET ...` updating `discovery_source`, `file_size_bytes`, `file_mtime`, `wal_size_bytes`, `wal_mtime`, and `ingested_at = NOW()`.
- **Transactional API**:
  - Add `persist_ingestion_batch(events: list[UsageEventRow], file_states: list[IngestionFileState], *, merge_on_conflict: bool = True) -> None`, which calls `self.ensure_schema()` first and then commits both event upserts (including superseded-key cleanup when `merge_on_conflict=False`) and file-state upserts in a single DuckDB transaction.
  - Keep `update_all_events(events: list[UsageEventRow], *, merge_on_conflict: bool = False) -> None` calling `self.ensure_schema()` and delegating to `_upsert_events_in_tx` for backwards compatibility.

### 3. Service Orchestration (`src/coding_agent_usage_monitors/antigravity_token_usage/ingestion/service.py`)

- Update `IngestionService.ingest(override_env: dict[str, str] | None = None, full_refresh: bool = False) -> IngestionCounters`:
  1. Call `self._repository.ensure_schema()`.
  2. Discover candidate SQLite databases via `discover_databases(override_env=override_env)`.
  3. Load `prior_file_states = {} if full_refresh else self._repository.get_all_file_states()`.
  4. For each discovered database `db`:
     - Snapshot `current_file_state = _build_file_state(db)` **before** opening or parsing the SQLite file:
       - Resolve `canonical_path = db.database_path.resolve()` (SQLite opens the resolved target and places `-wal` adjacent to it, not next to a symlink).
       - Stat `canonical_path` for `file_size_bytes` and `file_mtime` (`datetime.fromtimestamp(st.st_mtime, tz=UTC)`).
       - Stat `Path(f"{canonical_path}-wal")` for `wal_size_bytes` and `wal_mtime`: treat `FileNotFoundError` cleanly as absent `(None, None)` so concurrent checkpoints never fail.
       - Catch any `OSError` on `canonical_path` or any non-`FileNotFoundError` `OSError` (e.g., `PermissionError` or I/O error) on `-wal` as a per-database failure (`databases_failed += 1`, append `str(canonical_path)` to `failed_databases`) and continue.
     - If `not full_refresh` and `_file_state_matches(prior_file_states.get(canonical_path_str), current_file_state)`:
       - Increment `counters.databases_skipped_unchanged += 1` and skip opening/parsing this DB.
     - Otherwise parse with `parse_database(db)`:
       - On success, collect events and append `current_file_state` to `parsed_file_states`.
       - On failure, log and increment `counters.databases_failed` / append to `counters.failed_databases`.
  5. **Atomicity on failure**: If `counters.databases_failed > 0`, log error and return without modifying either `antigravity_usage_events` or `antigravity_ingestion_files`.
  6. **Fast no-op path**: If `not parsed_file_states` (either 0 discovered DBs or all discovered DBs were skipped unchanged), return immediately without opening a DuckDB write transaction.
  7. Deduplicate `all_candidate_events` via `deduplicate_events(...)`, populate counters, and call:
     ```python
     self._repository.persist_ingestion_batch(
         events=canonical_events,
         file_states=parsed_file_states,
         merge_on_conflict=not full_refresh,
     )
     ```

#### Why Statting Before `parse_database()` Prevents Missed Concurrent Writes

If AntiGravity commits new rows to `.db-wal` *while* `parse_database()` is reading an earlier SQLite snapshot:
- `current_file_state` holds the **pre-write** `(db_size, db_mtime, wal_size, wal_mtime)`.
- After the run persists that pre-write state, the next run sees the newer post-write stat on disk and re-parses the database, guaranteeing zero missed events.

#### Bounded Incremental Trade-Offs (Resolved by `--full-refresh`)

Two rare cross-database incremental edge cases are intentionally left to `--full-refresh` to avoid adding extra columns or cross-table lookups on every incremental write:

1. **Cross-database transitive key promotion**: In incremental mode, SQL `ON CONFLICT (event_key)` merges events sharing the same canonical `event_key`. If an event was previously ingested from DB A under a lower-precedence key (e.g., `message:X`) and a different database DB B later introduces both `message:X` and `response:Y`, incremental upsert inserts `response:Y` without removing `message:X`. Running `agy-token-usage ingest --full-refresh` globally re-deduplicates all on-disk DBs into `response:Y` and executes the superseded-key cleanup step (`DELETE ... WHERE event_key IN (...)`) to remove the orphaned `message:X` row while preserving unrelated historical events.
2. **Cross-database timestamp rank precedence**: Because `antigravity_usage_events` does not persist `timestamp_rank`, incremental SQL conflict merges select the earliest non-null `event_timestamp` (`LEAST`). If two *different* `.db` files contain the same `event_key` where one only has a `trajectory_metadata_blob` timestamp (rank `1`, conversation start — typically earlier) and the other has an explicit generator/step timestamp (rank `3`, turn completion), incremental `LEAST` selects the earlier rank-`1` timestamp rather than preferring rank `3`. Running `agy-token-usage ingest --full-refresh` restores full rank-based timestamp precedence (Decision 16) for all conflicting `event_key`s.

### 4. CLI (`src/coding_agent_usage_monitors/antigravity_token_usage/cli.py`)

- Add `--full-refresh` option to `ingest_command` (default `False`), matching `pi_token_usage` and `opencode_token_usage`.
- Thread `full_refresh: bool = False` through `_run_ingestion(...)` into `service.ingest(override_env=override_env, full_refresh=full_refresh)`.
- Update `_emit_summary(counters)` to print `databases_skipped_unchanged={counters.databases_skipped_unchanged}` after `databases_discovered`.

### 5. Documentation & Tests

- **`documents/TDD_ANTIGRAVITY_INGESTION.md`**:
  - Update Sections 1, 2, 3, 4.3, 5, 6.2, 8.5, 10.2, 10.4, 12, and 13.6 to document `antigravity_ingestion_files`, WAL-aware incremental skipping, `--full-refresh`, vectorized `UNNEST` upserts, merge-preserving conflict semantics, superseded-key cleanup, and bounded incremental trade-offs.
- **`tests/antigravity_ingestion/test_repository.py`**:
  - Verify `ensure_schema()` creates `antigravity_ingestion_files`.
  - Verify vectorized `update_all_events()` / `persist_ingestion_batch()` handles empty lists, all-`None` optional columns, and legacy tables without `model_id`.
  - Verify `merge_on_conflict=True` preserves higher-priority `discovery_source` (and its `session_id`), `GREATEST` token counters with recomputed `total_tokens`, non-default `model_code`, `COALESCE` IDs, and earliest non-null `event_timestamp`.
  - Verify `merge_on_conflict=False` authoritatively overwrites with incoming deduplicated values (preserving non-null `model_id` via `COALESCE`) and deletes superseded lower-precedence `event_key` rows (`provider:` / `message:`) carried by promoted canonical rows while preserving unrelated historical rows.
  - Verify `get_all_file_states()` round-trips `IngestionFileState` with both present and absent WAL metadata.
- **`tests/antigravity_ingestion/test_service.py`**:
  - Verify second run over unchanged `.db` files skips parsing (`databases_skipped_unchanged == 1`, `databases_parsed == 0`, `canonical_events_written == 0`) while keeping stored events intact.
  - Verify a valid `.db` with 0 token-bearing events (`canonical_events == []`, `parsed_file_states != []`) still persists its `antigravity_ingestion_files` row and is skipped on subsequent incremental runs.
  - Verify modifying a `.db` file (or appending to its `-wal` sidecar in WAL mode without modifying `.db` mtime/size) triggers re-ingestion of only the changed database.
  - Verify changing `discovery_source` triggers re-parsing and updates `antigravity_ingestion_files.discovery_source`; on incremental runs (`merge_on_conflict=True`), `antigravity_usage_events.discovery_source` upgrades when moving to a higher-priority source (e.g., `env` -> `cli`) while retaining the existing higher-priority source when moving to a lower-priority source (e.g., `default` -> `env`), and updates authoritatively under `full_refresh=True`.
  - Verify `full_refresh=True` bypasses the file-state cache, re-parses all databases, cleans up superseded lower-precedence keys from prior incremental transitive promotion, and refreshes `antigravity_ingestion_files`.
  - Verify incremental cross-DB duplicate ingestion preserves higher-priority `discovery_source` and maximum token counters.
  - Verify a parse failure (or `-wal` permission/stat failure) in one changed DB aborts writes to **both** `antigravity_usage_events` and `antigravity_ingestion_files`.
- **`tests/antigravity_cli/test_cli.py`**:
  - Verify `databases_skipped_unchanged=` appears in `ingest` output and `--full-refresh` forces re-parsing of previously ingested databases.

## Expected Outcomes

- **Steady-state runs (0–3 active sessions changed)**: Drops from scanning all historical `.db` files and row-by-row upserting all historical events to statting files + parsing only active `.db` files + single vectorized upsert (milliseconds instead of multi-second runs).
- **Full-refresh / initial backfill runs**: Vectorized `UNNEST` upsert eliminates the ~2.6 s / 1,000-row DuckDB `executemany` bottleneck (~275× faster write phase).
- **Consistent architecture**: AntiGravity joins Claude, Codex, and Pi in using DuckDB file-state bookkeeping and aligns with Pi/OpenCode on `--full-refresh`.
