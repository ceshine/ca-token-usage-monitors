# AntiGravity Token Monitor Usage

This document describes how to use the AntiGravity token usage monitor. For installation and shared workflows, see the main [README.md](./README.md).

## AntiGravity Usage

The AntiGravity token usage monitor (`agy-token-usage`) tracks token usage from local AntiGravity SQLite conversation databases (across CLI, IDE, and standalone installations) and aggregates daily usage and estimated costs in DuckDB.

### Ingest command

Ingest AntiGravity SQLite conversation databases into the local DuckDB database:

```bash
uv run agy-token-usage ingest
```

When neither `--data-dir` nor `ANTIGRAVITY_DATA_DIR` is set, `.db` files are auto-discovered recursively from the following conversation directories (in priority order; when `GEMINI_HOME` is set and non-empty, it replaces `~/.gemini` for all `antigravity*` directories below):

- `~/.gemini/antigravity/conversations/` (`default`)
- `~/.gemini/antigravity-cli/conversations/` (`cli`)
- `~/.gemini/antigravity-ide/conversations/` (`ide`)
- `~/.gemini/antigravity-acp/conversations/` (`acp`)
- `~/.gemini/antigravity-backup/conversations/` (`backup`)
- `~/.config/antigravity/conversations/` (`config`)

When `ANTIGRAVITY_DATA_DIR` is set (or `--data-dir` / `-s` is passed), its comma-separated root directories replace the default roots above and assign `discovery_source = "env"`. For each root, the tool scans `<root>/conversations` if that subdirectory exists, or `<root>` directly otherwise.

Useful options:

- `--database-path`, `-d`: Path to the DuckDB database file (see [Default Database Location](./README.md#default-database-location)).
- `--data-dir`, `-s`: Custom root directory or comma-separated list of roots for AntiGravity databases (overrides `ANTIGRAVITY_DATA_DIR` and replaces default discovery roots).
- `--full-refresh`: Bypass the `antigravity_ingestion_files` file-state cache and re-ingest all discovered databases (including superseded-key cleanup and full global deduplication).
- `--verbose`, `-v`: Enable info-level logs.

Examples:

```bash
# Ingest from auto-discovered AntiGravity conversation directories (incremental by default)
uv run agy-token-usage ingest

# Force a full re-ingestion of all discovered databases
uv run agy-token-usage ingest --full-refresh

# Ingest from a custom AntiGravity data directory or comma-separated roots
uv run agy-token-usage ingest --data-dir /path/to/antigravity-data
uv run agy-token-usage ingest -s /path/to/root-a,/path/to/root-b

# Ingest into a custom database path
uv run agy-token-usage ingest --database-path data/token_usage.duckdb
```

After ingestion, the command prints an ingestion summary (`databases_discovered`, `databases_skipped_unchanged`, `databases_parsed`, `databases_failed`, `raw_events_extracted`, `canonical_events_written`, `duplicate_events_merged`, and `missing_optional_tables`). If any database fails to parse, the command prints the `failed_database` paths, leaves the DuckDB tables unchanged, and exits with code `1`. Otherwise, it prints daily token usage and cost statistics for the last 7 days.

---

### Stats command

Aggregate and print daily AntiGravity token usage and estimated costs from the local DuckDB database:

```bash
uv run agy-token-usage stats
```

Useful options:

- `--database-path`, `-d`: Path to the DuckDB database file (see [Default Database Location](./README.md#default-database-location)).
- `--timezone`, `-tz`: Timezone for daily grouping (e.g., `UTC` or `America/New_York`). Defaults to local system time.
- `--since`: Include only usage on/after a date (`YYYY-MM-DD`).
- `--until`: Include only usage before a date, exclusive (`YYYY-MM-DD`).
- `--source`, `--discovery-source`, `-s`: Filter by `discovery_source` (repeatable or comma-separated; valid values: `default`, `cli`, `ide`, `acp`, `backup`, `config`, `env`).
- `--verbose`, `-v`: Enable info-level logs.

Examples:

```bash
# Display daily usage stats from the default database
uv run agy-token-usage stats

# Filter daily usage stats by date range and timezone
uv run agy-token-usage stats --since 2026-06-01 --until 2026-07-01 --timezone America/New_York

# Filter stats by discovery_source (e.g. standalone app only, or multiple sources)
uv run agy-token-usage stats --source default
uv run agy-token-usage stats -s default,cli

# Read stats from a custom database path
uv run agy-token-usage stats --database-path data/token_usage.duckdb
```

The command renders three tables—**Daily Token Usage**, **Daily Aggregated Usage**, and **Overall Token Usage by Model**—covering request counts, input, output, reasoning, cache read, cache write, and total tokens, along with estimated USD costs.

---

### Cost calculation

Costs are computed at report time from persisted token counts and model prices (sourced from [models.dev](https://models.dev/)). Normalized `gemini-*` and `claude-*` model codes are mapped to `google/<model>` and `anthropic/<model>` price keys (stripping reasoning-effort suffixes such as `-thinking`, `-xhigh`, `-high`, `-medium`, `-low`, `-extra-low`, `-tiered`, and `-max`, and falling back from `google/gemini-4-helium` to `google/gemini-helium` when absent).

For each event, cost is calculated across input tokens, combined output and reasoning tokens (`output_tokens + reasoning_tokens` billed at the output token rate), cache read tokens, and cache creation tokens (falling back to the input token rate if no cache-write rate is defined). Models without a matching entry in the pricing catalog report `$0.000000`. In particular, `Orchestrator (Argon)` (`gemini-pro-orchestrator-g1-pro`) and `Orchestrator (Neon)` (`gemini-pro-orchestrator-neon`) use a mixture of different underlying models, so their costs cannot be estimated from token usage alone and they report `$0.000000`.

---

## Internal Workflows

### Database Discovery and Read-Only Access

- **Canonical Path Deduplication:** Discovered `*.db` files are resolved via `Path.resolve()` so symlinks or overlapping roots are parsed once, retaining the highest-priority `discovery_source` label (`default` > `cli` > `ide` > `acp` > `backup` > `config` > `env`).
- **Session Attribution:** Each database's `session_id` is derived from its `.db` filename stem.
- **Read-Only Snapshots:** Source SQLite databases are opened in read-only URI mode (`?mode=ro`) with a 5-second `PRAGMA busy_timeout` inside a single deferred read transaction, avoiding lock contention or writes to active AntiGravity databases.

### Protobuf Parsing, Normalization, and Deduplication

- **Wire-Format Extraction:** A built-in Protocol Buffers wire reader extracts token-bearing primary and retry `ModelUsage` records from the required `gen_metadata` table and optional `steps` table, using `trajectory_metadata_blob` (rank `1`) and file modification time (rank `0`) as timestamp fallbacks when explicit generator/step timestamps (rank `3`) are unavailable.
- **Model Resolution:** Both the normalized `model_code` and raw numeric `model_id` are extracted and stored in DuckDB so historical records can be re-normalized if numeric model ID mappings are updated later. When `ModelUsage.model_id` is absent, effort-qualified display names (e.g., `gemini-3.8-flash-high`) are preferred over bare internal slugs (e.g., `gemini-3.8-flash-n`).
- **Global Deduplication:** Candidate events across rows, tables, and databases are deduplicated by identity keys in preference order (`response:<response_id>`, `provider:<provider_assigned_message_id>`, `message:<message_id>`, and for primary records lacking those `ModelUsage` IDs, `request:<session_id>:<request_id>`), including transitive matches. Identical anonymous retry mirrors within a row are suppressed, while distinct retries and events without any identity key are kept separate via fallback keys. Merged duplicates take the maximum of each token counter, prefer the highest-priority `discovery_source`, and select the highest-ranked (or earliest, on tie) timestamp.

### Incremental Ingestion and Transactional Upsert

- **WAL-Aware File Bookkeeping:** Source `.db` files and their optional SQLite `-wal` sidecars are tracked in `antigravity_ingestion_files` (capturing size, mtime, and `discovery_source` before opening SQLite). Unchanged databases are skipped on normal runs; `--full-refresh` bypasses the cache.
- **All-or-Nothing Parsing:** If any selected SQLite database fails to stat, open, or parse, ingestion aborts without modifying either `antigravity_usage_events` or `antigravity_ingestion_files`.
- **Vectorized Idempotent Persistence:** On success, canonical events and file states are written atomically in a single DuckDB transaction using vectorized `UNNEST` upserts (`INSERT ... SELECT UNNEST(...) ON CONFLICT (event_key) DO UPDATE`). Incremental runs apply merge-preserving conflict rules, while `--full-refresh` removes superseded lower-precedence keys and authoritatively refreshes conflicting rows, preserving historical events even if the original `.db` session files are later removed.

### Maintaining Model Mappings

When new AntiGravity models are released or unmapped `model_placeholder_m<N>` / `antigravity-model-<N>` codes appear in usage stats, use the [antigravity-model-mapping skill](./skills/antigravity-model-mapping/SKILL.md) to identify numeric `model_id`-to-name mappings by inspecting the `agy` CLI binary, local AntiGravity SQLite conversation databases, and DuckDB, then update the parser, pricing patterns, docs, tests, and persisted DuckDB rows.
