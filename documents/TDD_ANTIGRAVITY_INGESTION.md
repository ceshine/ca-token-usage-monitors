# Token Ingestion Technical Design (AntiGravity SQLite -> DuckDB)

Created: 2026-06-23
Status: Implemented

## 1. Scope

This document defines ingestion of local AntiGravity conversation SQLite databases into DuckDB for a new `antigravity_token_usage` package.

In scope:

- Discover AntiGravity conversation databases from standard locations and `ANTIGRAVITY_DATA_DIR`.
- Label every discovered database by where it was found.
- Open source SQLite databases read-only.
- Decode documented Protocol Buffers fields without generated `.proto` files.
- Normalize model names, timestamps, and token counters.
- Deduplicate usage events across rows, tables, and databases.
- Persist the canonical event set into DuckDB.
- Track per-database file state (`.db` and optional SQLite `-wal` sidecar metadata) in DuckDB (`antigravity_ingestion_files`) to skip unchanged databases on incremental runs, with a `--full-refresh` bypass.
- Upsert deduplicated canonical events and updated file states atomically via vectorized bulk DuckDB upserts while preserving historical events from removed source SQLite files.

Out of scope:

- Statistics rendering, model pricing, and cost calculation.
- A persistent raw-event staging table.
- Per-row incremental tail checkpoints inside an active SQLite database (incremental skipping operates at the per-`.db`-file level).
- Retaining the filesystem path of the source database on canonical usage event rows (`antigravity_usage_events`).
- Generated Protocol Buffers code or a `.proto` dependency.

## 2. Finalized Product Decisions

1. A dedicated canonical-event field, `discovery_source`, records where the source database was discovered.
2. Supported source labels are `default`, `cli`, `ide`, `acp`, `backup`, `config`, and `env`.
3. A database located below `~/.gemini/antigravity-cli/conversations/` yields `discovery_source = 'cli'`, and below `~/.gemini/antigravity-acp/conversations/` yields `discovery_source = 'acp'`.
4. Discovery resolves every source database to a canonical path, deduplicates canonical paths, and processes them in deterministic order.
5. If the same physical database is reachable through more than one root, the source label from the first matching root in discovery-priority order wins.
6. Source database paths are never stored on canonical usage event rows (`antigravity_usage_events`). Canonical paths are persisted only in the separate `antigravity_ingestion_files` bookkeeping table for cross-run change detection (matching `claude_ingestion_files`, `codex_ingestion_files`, and `pi_ingestion_files`).
7. By default (`full_refresh=False`), ingestion checks each discovered database against `antigravity_ingestion_files` using `(discovery_source, file_size_bytes, file_mtime, wal_size_bytes, wal_mtime)` captured *before* opening SQLite. Unchanged databases are skipped; only new or modified databases are parsed and deduplicated in memory. When `full_refresh=True` (`--full-refresh`), the file-state cache is bypassed so every discovered database is parsed and globally deduplicated in memory.
8. On a successful run with one or more parsed databases, ingestion persists canonical events and updated file states atomically in one DuckDB transaction using vectorized bulk upserts (`INSERT INTO ... SELECT UNNEST(...) ON CONFLICT DO UPDATE`). Incremental runs use merge-preserving conflict updates (maximum token counters, higher-priority `discovery_source`, non-default `model_code`, `COALESCE` on IDs, earliest non-null timestamp); `--full-refresh` runs delete any orphaned lower-precedence `event_key` rows superseded by promoted canonical rows in the batch and authoritatively overwrite conflicting rows with the freshly globally-deduplicated values (still preserving non-null `model_id` via `COALESCE`). Both modes preserve unrelated historical events when local source `.db` files are later cleaned up.
9. No `antigravity_raw_usage_events` table is created. Existing provider ingestors persist usable canonical events directly and do not use raw-event staging tables.
10. A duplicate event is identified by any documented non-empty identity key, in this preference order: response ID, provider-assigned message ID, then message ID. When all three `ModelUsage` IDs are absent on a primary event (as observed in `antigravity-acp` databases), a session-scoped request key (`request:<session_id>:<request_id>`) derived from enclosing generator/step metadata links matching `gen_metadata` and `steps` records.
11. Events without any identity key (including request key) are retained as distinct events. They cannot be safely cross-database deduplicated.
12. When duplicates merge, every token counter takes the maximum observed value rather than being summed.
13. Stored `discovery_source` for a merged event is selected by discovery priority: `default`, `cli`, `ide`, `acp`, `backup`, `config`, then `env`.
14. SQLite source files are always opened read-only.
15. A malformed or unreadable database fails that database for the run but does not prevent processing other discovered databases. Neither `antigravity_usage_events` nor `antigravity_ingestion_files` is updated (the batch persistence transaction is aborted) if any database fails.
16. Timestamp precedence follows the ccusage reference implementation: an explicit generator or step timestamp has rank `3`, a trajectory timestamp has rank `1`, and the source database modification time has rank `0`. Higher ranks win; equal ranks select the earlier timestamp.
17. Retry usages follow ccusage behavior: parse every token-bearing retry as a candidate event, without inferring whether it represents a failed attempt. A retry sharing an identity with another event merges through normal identity-based deduplication; one with a distinct or absent identity remains a separate event, except that within the same row, an anonymous retry (lacking all `ModelUsage` IDs) whose raw token signature duplicates the primary or an earlier anonymous retry is suppressed as a redundant mirror.
18. A deduplicated event stores exactly one `discovery_source`, selected by source priority. The initial implementation intentionally does not preserve every source location that contained a duplicate event.
19. `ANTIGRAVITY_DATA_DIR` follows ccusage override semantics: when the environment variable is present, its comma-separated roots replace all default roots entirely. The default roots are scanned only when the variable is absent; when `ANTIGRAVITY_DATA_DIR` is absent and `GEMINI_HOME` is set and non-empty, `GEMINI_HOME` overrides `~/.gemini` for all `antigravity*` default roots.
20. A missing primary `ModelUsage` is valid when retry usages are present. Parse and emit every token-bearing retry normally, inheriting enclosing metadata and timestamp fallback context; do not reject or skip the metadata solely because its primary usage field is absent.
21. `session_id` is required for every persisted event and is derived from the source database filename stem. Do not substitute an `unknown` value; a discovered database without a usable non-empty filename stem is a per-database ingestion failure.
22. Model-string normalization follows ccusage's `normalize_antigravity_model` rules exactly. Do not introduce generic provider-prefix stripping, punctuation rewriting, or version-suffix removal beyond those explicit rules.
23. Each source database is read through one explicit deferred read transaction with a bounded five-second SQLite busy timeout. The first schema read establishes a consistent SQLite snapshot for all table checks and source queries. A concurrent successful writer commit does not invalidate that snapshot; because the file-state fingerprint (`.db` plus optional `-wal`) is stat-captured *before* opening the SQLite snapshot, any concurrent commit produces a newer on-disk state and is picked up on the next ingestion run. SQLite busy, locked, I/O, or query failures remain per-database failures and abort the persistence transaction.

Decision 15 ensures that a partial discovery/parsing failure never writes incomplete results to the canonical data set or advances file-state checkpoints.

## 3. Package Layout

Create the following package structure:

```text
src/coding_agent_usage_monitors/antigravity_token_usage/
    __init__.py
    __main__.py
    ingestion/
        __init__.py
        errors.py
        schemas.py
        discovery.py
        protobuf.py
        parser.py
        dedupe.py
        repository.py
        service.py
```

Responsibilities:

- `schemas.py`: frozen typed rows (`DiscoveredDatabase`, `RawUsageEvent`, `UsageEventRow`, `IngestionFileState`) and result/counter models.
- `discovery.py`: root resolution, recursive `.db` collection, canonicalization, deduplication, and source assignment.
- `protobuf.py`: defensive low-level protobuf wire-format reader.
- `parser.py`: read-only SQLite querying and AntiGravity-specific blob extraction.
- `dedupe.py`: event identities, connected-duplicate merging, and canonical-source selection.
- `repository.py`: DuckDB schema creation (`antigravity_usage_events` and `antigravity_ingestion_files`), file-state lookup, and vectorized transactional upserts (`update_all_events`, `persist_ingestion_batch`).
- `service.py`: discovery, WAL-aware incremental change detection (with `full_refresh` bypass), parse orchestration, error accumulation, deduplication, and atomic persistence.
- `errors.py`: contextual exceptions for discovery, SQLite/schema, and protobuf parsing failures.

A CLI, stats package, pricing rules, and a `pyproject.toml` script entry point can be designed separately once ingestion behavior is agreed.

## 4. Discovery and Source Attribution

### 4.1 Default roots

Search the following conversation directories in this exact order:

| Priority | Conversations directory | `discovery_source` |
| --- | --- | --- |
| 1 | `~/.gemini/antigravity/conversations/` | `default` |
| 2 | `~/.gemini/antigravity-cli/conversations/` | `cli` |
| 3 | `~/.gemini/antigravity-ide/conversations/` | `ide` |
| 4 | `~/.gemini/antigravity-acp/conversations/` | `acp` |
| 5 | `~/.gemini/antigravity-backup/conversations/` | `backup` |
| 6 | `~/.config/antigravity/conversations/` | `config` |

When `GEMINI_HOME` is set and non-empty (and `ANTIGRAVITY_DATA_DIR` is absent), it replaces `~/.gemini` as the base directory for priorities 1–5 (`antigravity`, `antigravity-cli`, `antigravity-ide`, `antigravity-acp`, and `antigravity-backup`). Missing roots are ignored.

### 4.2 `ANTIGRAVITY_DATA_DIR`

When `ANTIGRAVITY_DATA_DIR` is present, it is a comma-separated list of override roots. Its non-empty entries replace the default roots in Section 4.1; do not scan any default root in that case. For each entry:

1. Expand the user directory marker and resolve the root when it exists.
2. If `root/conversations/` exists and is a directory, scan that directory.
3. Otherwise, scan `root` directly if it is a directory.
4. Assign every database found through this configuration `discovery_source = 'env'`.

The roots retain comma-separated input order before final path sorting. An environment variable set to an empty or whitespace-only value is still an override and therefore discovers no roots, matching ccusage behavior.

### 4.3 Collection and canonicalization

For every selected conversations directory:

1. Recursively collect regular files with a case-sensitive `.db` suffix.
2. Canonicalize each file with `Path.resolve()` to resolve symlinks and aliases.
3. Deduplicate using the canonical absolute path.
4. If a canonical path is found by multiple roots, retain the source assignment from the earliest root in Section 4.1/4.2 order.
5. Return candidates sorted by canonical path string.

The internal discovery model is:

```python
@dataclass(frozen=True)
class DiscoveredDatabase:
    database_path: Path
    discovery_source: str
    session_id: str
```

`session_id` is the required, non-empty database filename stem. A database without a usable filename stem is rejected as a per-database ingestion failure. `database_path` must not be persisted on `antigravity_usage_events` rows (it is stored only in `antigravity_ingestion_files` for cross-run change detection).

## 5. DuckDB Data Model

Persist canonical deduplicated usage events in `antigravity_usage_events` and per-database change-detection bookkeeping in `antigravity_ingestion_files`:

```sql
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

Notes:

- `event_key` is deterministic for events having an identity: it uses the highest-preference identity key available (`response:`, then `provider:`, then `message:`, or `request:<session_id>:<request_key>` when `ModelUsage` lacks those three IDs).
- An event without any identity receives an internal fallback key derived from the canonical source path, source table, source row index, and repeated-usage ordinal. The path itself is not stored in a separate column on `antigravity_usage_events`.
- `session_id` is required and is always the source database filename stem; a source database with no usable non-empty stem fails ingestion rather than storing a synthetic identifier.
- `model_id` stores the raw numeric AntiGravity model ID alongside the normalized `model_code` so future model mapping updates can re-resolve model codes without needing original SQLite files on disk.
- `discovery_source` is the single selected source for a canonical event. It does not attempt to represent every source location that contained a duplicate copy.
- `antigravity_ingestion_files` mirrors `claude_ingestion_files`, `codex_ingestion_files`, and `pi_ingestion_files`, extended with `discovery_source` and SQLite WAL sidecar metadata (`wal_size_bytes`, `wal_mtime` for `<database_path>-wal`, `NULL` when absent) so WAL-mode writes without a main-`.db` checkpoint are always detected.
- Each `antigravity_ingestion_files` snapshot is stat-captured *before* opening the SQLite database for parsing, ensuring concurrent writes during a parse remain newer on disk and are picked up on the next run.

## 6. Source SQLite Access

### 6.1 Read-only connections

Use the Python standard library `sqlite3` module and a URI connection in read-only, explicit-transaction mode:

```python
connection = sqlite3.connect(
    f"{database_path.as_uri()}?mode=ro",
    uri=True,
    isolation_level=None,
)
connection.execute("PRAGMA busy_timeout = 5000")
```

`busy_timeout` is measured in milliseconds and causes SQLite to wait and retry briefly only for lock contention. It is not a query timeout and does not prevent a concurrent writer from committing. If the timeout expires, the resulting busy/locked error is a per-database ingestion failure.

The implementation must never write to, migrate, or create a source AntiGravity database.

### 6.2 Consistent read snapshot

Before any schema check or source-table query, execute a deferred `BEGIN` transaction:

```python
connection.execute("BEGIN")
connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchall()
```

`BEGIN` does not write a snapshot file and, for a deferred transaction, does not itself necessarily establish the read snapshot. The first read of `sqlite_master` establishes SQLite's in-memory logical snapshot. In WAL mode it pins the reader to the WAL state visible at that point; in rollback-journal mode SQLite provides the equivalent stable page view.

Perform every `sqlite_master` table-existence check and every source-table `SELECT` in this same transaction. Fetch the rows/blobs required for parsing, then commit and close the read-only connection before protobuf parsing and DuckDB persistence. On an exception, roll back if possible and close the connection.

Do not use `BEGIN IMMEDIATE`, `BEGIN EXCLUSIVE`, `immutable=1`, direct filesystem copying of only the `.db` file, mtime/size checks, or `PRAGMA data_version` as an intra-run read-consistency mechanism. They either interfere with writers, can omit WAL state, or cannot reliably prove that no concurrent write occurred during a read. A successful writer commit after the snapshot begins simply appears on the next ingestion run. Separately, cross-run incremental skipping uses a pre-parse stat of *both* `<database_path>` and `<database_path>-wal` stored in `antigravity_ingestion_files`; because that stat is captured *before* `BEGIN`, any concurrent write committed during parsing produces a newer on-disk fingerprint and is guaranteed to be ingested on the next run.

### 6.3 Required and optional tables

The parser must query:

```sql
SELECT idx, data FROM gen_metadata ORDER BY idx ASC;
```

`gen_metadata` is required. A missing table is a database parse failure.

Before querying optional tables, inspect `sqlite_master`:

```sql
SELECT 1
FROM sqlite_master
WHERE type = 'table' AND name = ?;
```

If present, query:

```sql
SELECT idx, metadata
FROM steps
WHERE metadata IS NOT NULL
ORDER BY idx ASC;
```

```sql
SELECT data
FROM trajectory_metadata_blob
ORDER BY rowid ASC;
```

Each trajectory blob contains a database-level timestamp fallback; its exact mapping and use are defined in Section 8.3.

## 7. Protocol Buffers Wire Reader

No generated protobuf code is required. `protobuf.py` implements only the documented wire-format primitives.

Each field tag is interpreted as:

```text
tag = (field_number << 3) | wire_type
```

Supported wire types:

| Wire type | Meaning | Action |
| --- | --- | --- |
| 0 | Varint | Read an unsigned LEB128 integer, at most 10 bytes for `uint64`. |
| 1 | Fixed64 | Consume exactly 8 bytes. |
| 2 | Bytes/String | Read a varint length then consume exactly that many bytes. |
| 5 | Fixed32 | Consume exactly 4 bytes. |

The reader must:

- preserve repeated fields and their source order;
- reject protobuf group wire types (`3` and `4`);
- reject truncated tags, values, length prefixes, and fixed-width payloads;
- reject overflowed or unterminated varints;
- reject a length prefix extending beyond the blob;
- decode declared string fields as UTF-8 and raise a contextual parse error on invalid text.

The parser should expose field access helpers that distinguish absent fields, incorrect wire types, and repeated byte fields.

## 8. Protobuf Extraction

### 8.1 Generator metadata

For each `gen_metadata.data` blob:

1. Read root field `1` as the `chat_model` submessage.
2. From `chat_model`, read:
   - field `3` varint: model ID;
   - field `4` bytes: primary `ModelUsage`;
   - field `9` bytes: `GenerationInfo`, whose field `4` is a `TimestampMessage`;
   - field `17` repeated bytes: retry usages, where nested field `2` is a `ModelUsage`;
   - field `19` (primary slug) and field `21` (display name), strings: raw model name, preferring an effort-qualified display name when field `19` lacks an effort suffix;
   - field `20` repeated bytes: key-value metadata entries (`field 1` key, `field 2` value) used to extract `request_id` (falling back to `<trajectory_id>-<gen_idx>`).
3. Emit one candidate event from the primary usage when it is token-bearing (attaching the extracted `request_key` when all `ModelUsage` IDs are absent).
4. Emit one candidate event for every token-bearing retry usage, inheriting model/provider/timestamp context when the retry usage lacks it, while suppressing intra-row anonymous retry duplicates whose raw token counters exactly mirror the primary or an earlier anonymous retry. Do not infer a failure state or discard distinct retry usages merely because they came from retry metadata.

### 8.2 Step metadata

For each `steps.metadata` blob:

1. Read timestamp from field `8`, otherwise field `1`.
2. Read primary usage from field `9`.
3. Read `model_info` from field `24`:
   - field `1` varint: model ID;
   - field `7` varint: provider;
   - field `12` (primary slug) and field `8` (display name), strings: model name, preferring an effort-qualified display name when field `12` lacks an effort suffix.
4. Read field `20` bytes (request reference: `field 1` `trajectory_id`, `field 3` `gen_idx` defaulting to `0`) to derive `<trajectory_id>-<gen_idx>` as `request_key` when `ModelUsage` IDs are absent.
5. Read field `28` repeated retry usages, with nested field `2` as `ModelUsage`.
6. Emit token-bearing primary and retry candidate events following the same inheritance and intra-row anonymous retry mirror suppression rules as generator metadata. Do not infer a failure state for retries.

### 8.3 Trajectory metadata

Each `trajectory_metadata_blob.data` value decodes as a `TrajectoryMetadata` message:

```text
TrajectoryMetadata
└── field 2 (bytes): TimestampMessage
    ├── field 1 (varint): Unix epoch seconds
    └── field 2 (varint): nanoseconds
```

Trajectory metadata does not yield usage events and does not contain a `ModelUsage` path. Query rows in ascending `rowid` order and retain the first valid decoded timestamp. Use that single database-level value only as the timestamp fallback for events in that database that do not have an explicit generator or step timestamp.

### 8.4 `ModelUsage`

Decode these fields when present:

| Field | Type | Meaning |
| --- | --- | --- |
| 1 | varint | model ID |
| 2 | varint | input tokens |
| 3 | varint | total output tokens |
| 4 | varint | cache creation tokens |
| 5 | varint | cache read tokens |
| 6 | varint | provider ID |
| 7 | string | message ID |
| 9 | varint | reasoning tokens |
| 10 | varint | visible output tokens |
| 11 | string | response ID |
| 12 | string | provider-assigned message ID |

Absent token fields default to zero. Values must be non-negative integers representable by the DuckDB `BIGINT` target columns.

### 8.5 Timestamps and fallback precedence

Decode `TimestampMessage` as:

| Field | Type | Meaning |
| --- | --- | --- |
| 1 | varint | Unix epoch seconds |
| 2 | varint | nanoseconds |

Convert it to a UTC timestamp using:

```text
epoch_ms = (seconds * 1000) + (nanos / 1_000_000)
```

Assign a timestamp rank to every candidate event:

| Rank | Source |
| --- | --- |
| 3 | Explicit generator or step timestamp |
| 1 | First valid trajectory timestamp for the database |
| 0 | Source database modification time |

Use the highest-rank timestamp while merging duplicate events. If ranks are equal, use the earlier timestamp. On `antigravity_usage_events`, the file modification time is used only as a fallback timestamp input and the database path is not stored on event rows (file metadata is tracked separately in `antigravity_ingestion_files`).

## 9. Normalization

### 9.1 Token counters

For each parsed usage event, calculate canonical token values as follows:

```python
total_output_tokens = max(raw.total_output_tokens, raw.visible_output_tokens + raw.reasoning_tokens)
output_tokens = max(raw.visible_output_tokens, total_output_tokens - raw.reasoning_tokens)
reasoning_tokens = max(raw.reasoning_tokens, total_output_tokens - output_tokens)
total_tokens = input_tokens + cache_creation_tokens + cache_read_tokens + total_output_tokens
```

All normalized counts must be non-negative.

### 9.2 Model resolution

Resolve the model for each candidate event in this order, matching ccusage:

1. The candidate `ModelUsage.field 1` numeric model ID, when non-zero.
2. The enclosing normalized raw model string.
3. The enclosing metadata numeric model ID.
4. The inherited generation model, when applicable.
5. `gemini-internal-model` when no preceding source resolves a model.

For generator context, the inherited generation model is established from the row's raw name, then its metadata model ID, then its primary usage model ID, and then the last previously resolved generation model. For step context, it is established from the step raw name, then its metadata model ID, then the latest resolvable model from the generation rows. Thus, an individual retry or primary usage with its own numeric model ID overrides a raw model name inherited from its enclosing generator or step metadata.

Alongside `model_code`, extract and persist the raw numeric `model_id` (`resolve_raw_model_id`) for each candidate event by selecting the first non-zero numeric ID in precedence order:
1. The candidate `ModelUsage.field 1` numeric model ID (`usage_model_id`).
2. The enclosing metadata numeric model ID (`meta_model_id`).
3. The inherited generation numeric model ID (`inherited_model_id`).
4. `None` when no numeric model ID is present.

Numeric IDs resolve through this mapping:

| Model ID | Canonical name |
| --- | --- |
| `246` | `gemini-2.5-pro` |
| `312` | `gemini-2.5-flash` |
| `313`, `329` | `gemini-2.5-flash-thinking` |
| `330` | `gemini-2.5-flash-lite` |
| `281`, `282` | `claude-4-sonnet` |
| `290`, `291` | `claude-4-opus` |
| `333`, `334` | `claude-4.5-sonnet` |
| `340`, `341` | `claude-4.5-haiku` |
| `342` | `gpt-oss-120b-medium` |
| `1009` | `gemini-3-pro-image` |
| `1011`, `1012` | `claude-opus-4-5` |
| `1018` | `gemini-3-flash-preview` |
| `1020` | `gemini-3.5-flash-medium` |
| `1021` | `gemini-3.1-flash-image` |
| `1026` | `claude-opus-4-6` |
| `1035` | `claude-sonnet-4-6` |
| `1036`, `1037` | `gemini-3.1-pro` |
| `1050` | `gemini-3.1-flash-lite-preview` |
| `1059` | `gemini-for-google-3.1-flash` |
| `1071`, `1251` | `gemini-3.6-flash-high` |
| `1072`, `1252` | `gemini-3.6-flash-medium` |
| `1073`, `1253` | `gemini-3.6-flash-low` |
| `1149` | `gemini-3.5-flash` |
| `1187` | `gemini-3.5-flash-extra-low` |
| `1188` | `ark-v4xs` |
| `1196` | `gemini-3.6-flash` |
| `1198` | `gemini-3.5-flash-lite` |
| `1250` | `glm-5.2-fp8` |
| `1254` | `claude-opus-4-8` |
| `1298` | `gemini-3.7-flash-high` |
| `1299` | `gemini-3.7-flash-medium` |
| `1300` | `gemini-3.7-flash-low` |
| `1318` | `gemini-3.8-flash-high` |
| `1319` | `gemini-3.8-flash-medium` |
| `1320` | `gemini-3.8-flash-low` |
| `1322` | `gemini-3.8-flash-tiered` |
| `1368` | `claude-opus-5-5` |
| `1377` | `claude-sonnet-5-5` |
| `1400` | `claude-opus-5-5-low` |
| `1401` | `claude-opus-5-5-medium` |
| `1402` | `claude-opus-5-5-high` |
| `1403` | `claude-sonnet-5-5-low` |
| `1404` | `claude-sonnet-5-5-medium` |
| `1405` | `claude-sonnet-5-5-high` |
| `1406` | `claude-opus-5-5-max` |
| `1407` | `claude-sonnet-5-5-max` |
| `1417` | `gemini-4-argon-high` |
| `1418` | `gemini-4-argon-medium` |
| `1419` | `gemini-4-argon-low` |
| `1427` | `gemini-4-carbon-high` |
| `1437` | `gemini-4-carbon-medium` |
| `1438` | `gemini-4-carbon-low` |
| `1461`, `1525` | `gemini-4-hydrogen-high` |
| `1462`, `1526` | `gemini-4-hydrogen-medium` |
| `1463`, `1527` | `gemini-4-hydrogen-low` |
| `1464`, `1528` | `gemini-4-hydrogen-xhigh` |
| `1465`, `1534` | `gemini-4-neon-low` |
| `1466`, `1533` | `gemini-4-neon-medium` |
| `1467`, `1532` | `gemini-4-neon-high` |
| `1468`, `1535` | `gemini-4-neon-xhigh` |
| `1537` | `gemini-pro-orchestrator-neon` |
| `1556` | `gemini-4-helium-high` |
| `1557` | `gemini-4-helium-medium` |
| `1558` | `gemini-4-helium-low` |
| `1559` | `gemini-4-helium-xhigh` |
| `1668` | `gemini-pro-orchestrator-g1-pro` |
| Unlisted ID below `1000` | `antigravity-model-{model_id}` |
| `1000+` | `model_placeholder_m{model_id - 1000}` |

Normalize a resolved model string as follows:

1. Trim surrounding whitespace. An empty result is missing.
2. Match the lowercased string against the parenthesized effort and orchestrator aliases below.
3. If no parenthesized alias matched, discard the first `(` and everything after it, then trim the remaining base string and match it against the base aliases below.
4. If still unmatched, replace ASCII spaces with hyphens. Return that converted value only when it begins with `gemini-`, `claude-`, or `gpt-`; otherwise preserve the trimmed original string, including its original case and punctuation.

Parenthesized aliases match Gemini (`flash`, `argon`, `hydrogen`, `carbon`, `neon`, or `helium` with effort `xhigh`, `high`, `medium`, or `low`, plus versionless `Gemini Helium (<effort>)`), Claude (`opus` or `sonnet` with dotted version and effort `low`, `medium`, `high`, or `max`), and Orchestrator variants (`argon` or `neon`):

```text
gemini <version> <flash|argon|hydrogen|carbon|neon|helium> (<xhigh|high|medium|low>) -> gemini-<version>-<flash|argon|hydrogen|carbon|neon|helium>-<effort>
gemini helium (<xhigh|high|medium|low>) -> gemini-4-helium-<effort>
claude <opus|sonnet> <major.minor> (<low|medium|high|max>) -> claude-<opus|sonnet>-<major-minor>-<effort>
orchestrator (argon) -> gemini-pro-orchestrator-g1-pro
orchestrator (neon) -> gemini-pro-orchestrator-neon
```

Base aliases are:

| Raw lowercased base | Canonical model code |
| --- | --- |
| `gemini 4 helium`, `gemini 4 helium thinking`, `gemini helium`, `gemini helium thinking`, `gemini-helium`, `gemini-helium-thinking` | `gemini-4-helium` |
| `gemini-helium-xhigh`, `gemini-helium-high`, `gemini-helium-medium`, `gemini-helium-low` | `gemini-4-helium-<effort>` |
| `gemini 4 neon`, `gemini 4 neon thinking` | `gemini-4-neon` |
| `gemini 4 hydrogen`, `gemini 4 hydrogen thinking` | `gemini-4-hydrogen` |
| `gemini 4 carbon`, `gemini 4 carbon thinking` | `gemini-4-carbon` |
| `gemini 4 argon`, `gemini 4 argon thinking` | `gemini-4-argon` |
| `orchestrator` | `gemini-pro-orchestrator-g1-pro` |
| `gemini 3.8 flash`, `gemini 3.8 flash thinking` | `gemini-3.8-flash` |
| `gemini 3.8 flash tiered`, `gemini-3.8-flash-tiered` | `gemini-3.8-flash-tiered` |
| `gemini 3.7 flash`, `gemini 3.7 flash thinking` | `gemini-3.7-flash` |
| `gemini 3.7 pro`, `gemini 3.7 pro thinking` | `gemini-3.7-pro` |
| `gemini 3.6 flash`, `gemini 3 flash` | `gemini-3.6-flash` |
| `gemini 3.5 flash` | `gemini-3.5-flash` |
| `gemini 3.5 flash lite`, `gemini-3.5-flash-lite` | `gemini-3.5-flash-lite` |
| `gemini 3.1 flash lite`, `gemini-3.1-flash-lite` | `gemini-3.1-flash-lite-preview` |
| `gemini 3.1 flash image`, `gemini-3.1-flash-image-preview` | `gemini-3.1-flash-image` |
| `gemini for google 3.1 flash` | `gemini-for-google-3.1-flash` |
| `gemini 3.6 pro` | `gemini-3.6-pro` |
| `gemini 3 pro`, `gemini 3 pro thinking` | `gemini-3-pro` |
| `gemini 3 pro image` | `gemini-3-pro-image` |
| `gemini 2.5 flash` | `gemini-2.5-flash` |
| `gemini 2.5 pro` | `gemini-2.5-pro` |
| `gemini 2.0 flash`, `gemini 2 flash` | `gemini-2.0-flash` |
| `gemini 2.0 pro` | `gemini-2.0-pro` |
| `gemini 1.5 flash` | `gemini-1.5-flash` |
| `gemini 1.5 pro` | `gemini-1.5-pro` |
| `model_placeholder_m668` | `gemini-pro-orchestrator-g1-pro` |
| `model_placeholder_m559` | `gemini-4-helium-xhigh` |
| `model_placeholder_m558` | `gemini-4-helium-low` |
| `model_placeholder_m557` | `gemini-4-helium-medium` |
| `model_placeholder_m556` | `gemini-4-helium-high` |
| `model_placeholder_m537` | `gemini-pro-orchestrator-neon` |
| `model_placeholder_m468`, `model_placeholder_m535` | `gemini-4-neon-xhigh` |
| `model_placeholder_m465`, `model_placeholder_m534` | `gemini-4-neon-low` |
| `model_placeholder_m466`, `model_placeholder_m533` | `gemini-4-neon-medium` |
| `model_placeholder_m467`, `model_placeholder_m532` | `gemini-4-neon-high` |
| `model_placeholder_m464`, `model_placeholder_m528` | `gemini-4-hydrogen-xhigh` |
| `model_placeholder_m463`, `model_placeholder_m527` | `gemini-4-hydrogen-low` |
| `model_placeholder_m462`, `model_placeholder_m526` | `gemini-4-hydrogen-medium` |
| `model_placeholder_m461`, `model_placeholder_m525` | `gemini-4-hydrogen-high` |
| `model_placeholder_m438` | `gemini-4-carbon-low` |
| `model_placeholder_m437` | `gemini-4-carbon-medium` |
| `model_placeholder_m427` | `gemini-4-carbon-high` |
| `model_placeholder_m417` | `gemini-4-argon-high` |
| `model_placeholder_m418` | `gemini-4-argon-medium` |
| `model_placeholder_m419` | `gemini-4-argon-low` |
| `model_placeholder_m400` | `claude-opus-5-5-low` |
| `model_placeholder_m401` | `claude-opus-5-5-medium` |
| `model_placeholder_m402` | `claude-opus-5-5-high` |
| `model_placeholder_m403` | `claude-sonnet-5-5-low` |
| `model_placeholder_m404` | `claude-sonnet-5-5-medium` |
| `model_placeholder_m405` | `claude-sonnet-5-5-high` |
| `model_placeholder_m406` | `claude-opus-5-5-max` |
| `model_placeholder_m407` | `claude-sonnet-5-5-max` |
| `model_placeholder_m368` | `claude-opus-5-5` |
| `model_placeholder_m377` | `claude-sonnet-5-5` |
| `model_placeholder_m318` | `gemini-3.8-flash-high` |
| `model_placeholder_m319` | `gemini-3.8-flash-medium` |
| `model_placeholder_m320` | `gemini-3.8-flash-low` |
| `model_placeholder_m322` | `gemini-3.8-flash-tiered` |
| `model_placeholder_m298` | `gemini-3.7-flash-high` |
| `model_placeholder_m299` | `gemini-3.7-flash-medium` |
| `model_placeholder_m300` | `gemini-3.7-flash-low` |
| `model_placeholder_m254` | `claude-opus-4-8` |
| `model_placeholder_m71`, `model_placeholder_m251` | `gemini-3.6-flash-high` |
| `model_placeholder_m72`, `model_placeholder_m252` | `gemini-3.6-flash-medium` |
| `model_placeholder_m73`, `model_placeholder_m253` | `gemini-3.6-flash-low` |
| `model_placeholder_m250` | `glm-5.2-fp8` |
| `model_placeholder_m198` | `gemini-3.5-flash-lite` |
| `model_placeholder_m196` | `gemini-3.6-flash` |
| `model_placeholder_m188` | `ark-v4xs` |
| `model_placeholder_m149` | `gemini-3.5-flash` |
| `model_placeholder_m59` | `gemini-for-google-3.1-flash` |
| `model_placeholder_m50` | `gemini-3.1-flash-lite-preview` |
| `model_placeholder_m26` | `claude-opus-4-6` |
| `model_placeholder_m35` | `claude-sonnet-4-6` |
| `model_placeholder_m36`, `model_placeholder_m37`, `model_placeholder_m16` | `gemini-3.1-pro` |
| `model_placeholder_m21` | `gemini-3.1-flash-image` |
| `model_placeholder_m18`, `model_placeholder_m84`, `model_placeholder_m47` | `gemini-3-flash-preview` |
| `model_placeholder_m11`, `model_placeholder_m12` | `claude-opus-4-5` |
| `model_placeholder_m9` | `gemini-3-pro-image` |
| `model_placeholder_m132`, `model_placeholder_m133` | `gemini-3.5-flash-high` |
| `model_placeholder_m187` | `gemini-3.5-flash-extra-low` |
| `model_placeholder_m20` | `gemini-3.5-flash-medium` |
| `model_openai_gpt_oss_120b_medium` | `gpt-oss-120b-medium` |
| `gemini-pro-default`, `gemini-pro-agent` | `gemini-3.1-pro` |
| `gemini-3-flash-agent`, `gemini-3-flash-agent-a`, `gemini-3-flash-agent-b`, `gemini-3-flash-a`, `gemini-3-flash-b` | `gemini-3.5-flash-high` |
| `gemini-3-flash-c`, `gemini-3-flash` | `gemini-3-flash-preview` |
| `gemini-3.8-flash-n` | `gemini-3.8-flash` |
| `gemini-4-argon-trial` | `gemini-4-argon` |
| `gemini-3.5-flash-low` | `gemini-3.5-flash-medium` |
| `gemini-3.1-pro-high`, `gemini-3.1-pro-low` | `gemini-3.1-pro` |
| `gemini-3-pro-high`, `gemini-3-pro-low` | `gemini-3-pro` |
| `claude-opus-4-5@20251101` | `claude-opus-4-5` |
| `claude-opus-4-6@default` | `claude-opus-4-6` |
| `claude-sonnet-4-6@default` | `claude-sonnet-4-6` |
| `claude-opus-4-8@default` | `claude-opus-4-8` |
| `claude-opus-5-5@default` | `claude-opus-5-5` |
| `claude-sonnet-5-5@default` | `claude-sonnet-5-5` |
| `claude 3.7 sonnet`, `claude 3.7 sonnet thinking` | `claude-3-7-sonnet` |
| `claude 3.5 sonnet` | `claude-3-5-sonnet` |
| `claude 3.5 haiku` | `claude-3-5-haiku` |
| `claude 3 opus` | `claude-3-opus` |

Note that `Orchestrator (Argon)` (`gemini-pro-orchestrator-g1-pro`) and `Orchestrator (Neon)` (`gemini-pro-orchestrator-neon`) each use a mixture of different underlying models, so their costs cannot be estimated from token usage. Parenthesized orchestrator names are matched explicitly before stripping qualifiers, while bare `orchestrator` falls back to `gemini-pro-orchestrator-g1-pro`.

The numeric provider ID is retained as `provider_id`. Known source values are `3` (Vertex AI), `24` (Gemini), and `30` (Evergreen), but no provider display-name column is needed for ingestion.

## 10. Global Event Deduplication and Persistence

### 10.1 Identity keys

For each candidate event, create every available non-empty identity key:

1. `response:<response_id>`
2. `provider:<provider_assigned_message_id>`
3. `message:<message_id>`
4. `request:<session_id>:<request_key>` (only when items 1–3 are all absent and `request_key` is present)

The ordered list is used when selecting an `event_key`; all keys participate in duplicate matching.

### 10.2 Deduplication algorithm

1. Parse every selected database (only new or modified databases on incremental runs; every discovered database on `--full-refresh`) into one in-memory candidate event list.
2. Maintain an identity-key-to-event-slot index.
3. For each event, find all existing slots reached by any of its identity keys.
4. If none match, create a new slot.
5. If one or more slots match, merge all matching slots and the current event into one canonical slot.
6. Re-index every identity from the merged slot to the surviving slot.
7. Events with no identity never match another event and remain independent.

The implementation must handle transitive duplicate relationships. For example, an event matching A by `message:` and B by `response:` merges A and B even if A and B did not initially share a key.

### 10.3 Merge rules

When merging duplicate events:

- Take the maximum for `input_tokens`, `output_tokens`, `cache_creation_tokens`, `cache_read_tokens`, `reasoning_tokens`, and `total_output_tokens`.
- Recompute `total_tokens` from the resulting component values.
- Prefer a non-default model code over `gemini-internal-model`.
- Select `model_id` from candidate events with a non-default `model_code` (`model_code != 'gemini-internal-model'`), falling back to the first non-`None` `model_id`.
- Prefer an explicit provider ID to a missing provider ID.
- Union all identity keys.
- Select message IDs by identity preference: response ID, provider-assigned message ID, then message ID.
- Select `discovery_source` by the priority in Section 2.
- Select timestamps using the rank and equal-rank tie-breaker in Section 8.5.

### 10.4 Vectorized Upsert and File-State Transaction

The repository persists canonical events and updated file states atomically (`persist_ingestion_batch`) only when parsing every selected database succeeds:

1. Ensure `antigravity_usage_events` (including `ALTER TABLE antigravity_usage_events ADD COLUMN IF NOT EXISTS model_id BIGINT`) and `antigravity_ingestion_files` exist.
2. If zero databases were parsed (either zero discovered databases or all discovered databases matched `antigravity_ingestion_files` during an incremental run), skip opening a DuckDB write transaction and leave existing rows intact.
3. Begin a transaction.
4. When running in **full-refresh mode (`merge_on_conflict=False`)**, clean up superseded lower-precedence keys before upserting: for every canonical row in the batch whose `event_key` is a higher-precedence key (`response:<id>` or `provider:<id>`), collect any lower-precedence identity keys it carries (`provider:<provider_assigned_message_id>` and/or `message:<message_id>`) that are not themselves canonical `event_key`s in the batch, and delete any matching stale rows via a single vectorized `DELETE FROM antigravity_usage_events WHERE event_key IN (SELECT UNNEST($1::VARCHAR[]))`. Unrelated historical rows remain untouched.
5. Upsert all deduplicated canonical rows in one vectorized statement using `INSERT INTO antigravity_usage_events (...) SELECT UNNEST($1::VARCHAR[]), ... ON CONFLICT (event_key) DO UPDATE SET ...` (avoiding DuckDB Python's slow row-by-row `executemany`):
   - **Incremental mode (`merge_on_conflict=True`, default when `full_refresh=False`)**: Merge conflicting rows with the existing canonical row so unchanged source databases do not need to be re-parsed:
     - Keep the higher-priority `discovery_source` (and its paired `session_id`) according to Section 2 priority order (constructed from `dedupe.SOURCE_PRIORITY`: `default` < `cli` < `ide` < `acp` < `backup` < `config` < `env`), preferring `EXCLUDED` on ties.
     - Keep the earliest non-null `event_timestamp` (`COALESCE(LEAST(existing, EXCLUDED), EXCLUDED, existing)`).
     - Prefer a non-default `model_code` (`!= 'gemini-internal-model'`), and select `model_id` consistently via `COALESCE` (preserving the non-default row's `model_id` when the incoming row only resolved `gemini-internal-model`).
     - Take `GREATEST` for `input_tokens`, `output_tokens`, `reasoning_tokens`, `total_output_tokens`, `cache_creation_tokens`, and `cache_read_tokens`, and recompute `total_tokens` from the resulting maxima.
     - Merge nullable identifiers (`provider_id`, `response_id`, `provider_assigned_message_id`, `message_id`) via `COALESCE(EXCLUDED.<col>, existing.<col>)`.
   - **Full-refresh mode (`merge_on_conflict=False`, when `full_refresh=True`)**: Overwrite conflicting rows with the freshly globally-deduplicated `EXCLUDED.*` values while preserving existing non-null `model_id` values via `COALESCE(EXCLUDED.model_id, antigravity_usage_events.model_id)`.
6. Upsert the pre-parse `IngestionFileState` rows for all parsed databases into `antigravity_ingestion_files` in one vectorized `INSERT ... SELECT UNNEST(...) ON CONFLICT (database_path) DO UPDATE SET ...` statement.
7. Commit the transaction.

Notes:

- If any database fails to parse, do not begin the persistence transaction; return failure counters and leave both `antigravity_usage_events` and `antigravity_ingestion_files` unchanged.
- Two rare cross-database incremental edge cases are bounded trade-offs resolved by running `--full-refresh`:
  1. **Cross-database transitive identity promotion**: If an event previously ingested from DB A under `message:<id>` later appears in DB B with both `message:<id>` and `response:<id>`, incremental upsert inserts `response:<id>` without removing `message:<id>`. Running `--full-refresh` globally re-deduplicates all on-disk DBs and removes the orphaned `message:<id>` row via step 4's superseded-key cleanup.
  2. **Cross-database timestamp rank precedence**: Because `antigravity_usage_events` does not persist `timestamp_rank`, incremental SQL conflict merges select the earliest non-null `event_timestamp` (`LEAST`). If two different `.db` files share an `event_key` where one carries only a `trajectory_metadata_blob` timestamp (rank `1`, conversation start — typically earlier) and the other carries an explicit generator/step timestamp (rank `3`, turn completion), incremental `LEAST` picks the earlier rank-`1` timestamp rather than preferring rank `3`. Running `--full-refresh` restores full rank-based precedence (Decision 16) for all conflicting `event_key`s.

## 11. Open Questions

No unresolved ingestion-design questions remain.

## 12. Error Handling and Counters

The service should report at least:

- `databases_discovered`
- `databases_skipped_unchanged`
- `databases_parsed`
- `databases_failed`
- `raw_events_extracted`
- `canonical_events_written`
- `duplicate_events_merged`
- `missing_optional_tables`
- `failed_databases` (canonical paths for CLI/log output only)

Failures must include the canonical source path and enough context to diagnose the issue:

- SQLite open/query errors: source path and SQL/table context.
- Missing `gen_metadata`: source path and explicit required-table message.
- Blob decode errors: source path, table, row index, protobuf field path, and byte offset when available.
- Invalid timestamps or token values: source path, table, row index, and affected field.

The service may log per-database failures and continue parsing other databases. It must not update `antigravity_usage_events` or `antigravity_ingestion_files` when `databases_failed > 0`.

## 13. Test Plan

Create `tests/antigravity_ingestion/`.

### 13.1 Discovery tests

- Every default root (including `antigravity-acp/conversations` as `acp`) maps to the correct `discovery_source`.
- Files under `antigravity-cli/conversations` receive `cli`, and files under `antigravity-acp/conversations` receive `acp`.
- `GEMINI_HOME` overrides `~/.gemini` for all `antigravity*` roots when `ANTIGRAVITY_DATA_DIR` is absent; empty/whitespace `GEMINI_HOME` falls back to `~/.gemini`.
- Missing roots do not fail discovery.
- Environment roots select `root/conversations` when present and `root` otherwise.
- A present `ANTIGRAVITY_DATA_DIR` replaces default-root discovery; databases in default roots are not returned.
- An empty or whitespace-only `ANTIGRAVITY_DATA_DIR` discovers no roots and does not fall back to default-root discovery.
- Multiple comma-separated environment roots retain deterministic ordering.
- Recursive `.db` discovery includes nested database files.
- Canonical-path deduplication collapses symlink and alias paths.
- A duplicate reachable through multiple roots retains the earliest-priority label.
- Output paths are canonical and sorted.

### 13.2 Wire-reader tests

- Decode single and multi-byte varints.
- Decode fixed32, fixed64, and bytes fields.
- Preserve repeated fields in order.
- Reject truncated tags, values, fixed-width values, and byte payloads.
- Reject unterminated or overflowing varints.
- Reject invalid length prefixes and unsupported group wire types.
- Reject invalid UTF-8 in fields designated as strings.

### 13.3 SQLite/parser tests

Build temporary SQLite databases in test fixtures using encoded wire-format blobs; tests must not require real user databases.

- Parse a minimum valid `gen_metadata` row.
- Derive and persist `session_id` from the database filename stem.
- Reject a database with no usable non-empty filename stem without modifying the existing canonical event set.
- Parse model string, numeric-model fallback, and raw `model_id` extraction/inheritance.
- Parse a primary usage plus repeated retry usages.
- Parse and emit token-bearing retry usages when the enclosing generator or step metadata lacks a primary `ModelUsage`.
- Skip a primary or retry usage only when all token counters are zero.
- Parse optional `steps` when present.
- Accept absent optional tables.
- Reject absent required `gen_metadata`.
- Verify read-only behavior by using a source database that cannot be modified by the test process.
- Verify source-table existence checks and reads occur in one explicit deferred read transaction.
- In a WAL-mode two-connection fixture, verify rows committed after the reader's first schema read are absent from that run's snapshot and visible to a later run.
- Verify a busy/locked source connection after the bounded timeout is a per-database failure and leaves the existing canonical DuckDB event set unchanged.
- Verify timestamps, usage IDs, provider IDs, and all token counters.
- Decode a trajectory timestamp from root field `2` and verify that the first valid trajectory row is retained.
- Verify trajectory timestamps apply only when an event has no explicit generator or step timestamp.
- Verify source database modification time is the final timestamp fallback.

### 13.4 Normalization tests

- Cover every listed numeric model-ID mapping, including the unlisted-ID fallback.
- Cover the `1000+` placeholder rule and its explicit placeholder aliases.
- Cover the `gemini-internal-model` fallback when no usage or context model resolves.
- Cover every explicit ccusage string-normalization alias, every parenthesized effort alias, and the recognized-family fallback.
- Verify that an unrecognized raw string is returned in trimmed original form rather than receiving generic punctuation, prefix, or suffix rewriting.
- Verify that a candidate `ModelUsage.model_id` overrides an enclosing raw model string.
- Cover total-output/output/reasoning reconciliation when reported values conflict.
- Verify total tokens include input, both cache categories, and normalized total output.

### 13.5 Deduplication tests

- Deduplicate a generator and step event sharing each supported identity type (including session-scoped `request_key` fallback when `ModelUsage` IDs are absent).
- Verify anonymous retries mirroring primary/earlier retry token counters in the same row are suppressed, while distinct anonymous retries remain separate.
- Verify a retry sharing an identity with its primary usage merges under the normal token-maximum rules.
- Verify a token-bearing retry with a distinct or absent identity remains a separate event.
- Deduplicate events across separate `cli` and `ide` databases.
- Merge transitive identity connections.
- Select maximum counters field by field.
- Preserve a better model/provider when the first event lacks it.
- Select the source label using priority.
- Keep no-identity events distinct.
- Produce deterministic canonical event keys.
- Verify explicit generator/step timestamps (rank `3`) beat trajectory timestamps (rank `1`) and source file modification times (rank `0`).
- Verify equal-rank timestamps select the earlier value.

### 13.6 Service/repository tests

- A successful run upserts canonical event rows and `antigravity_ingestion_files` rows atomically while preserving historical rows whose `event_key` is not in the current batch.
- A repeated incremental run over unchanged databases skips parsing (`databases_skipped_unchanged == databases_discovered`, `databases_parsed == 0`, `canonical_events_written == 0`) and preserves existing canonical rows intact.
- Modifying a `.db` file, appending to its `-wal` sidecar in WAL mode without altering the `.db` file, or changing a database's `discovery_source` triggers re-ingestion of only the affected database (and a valid `.db` with zero token-bearing events still records its `antigravity_ingestion_files` state so it is skipped on subsequent runs).
- `full_refresh=True` (`--full-refresh`) bypasses `antigravity_ingestion_files`, re-parses all discovered databases, deletes any superseded lower-precedence `event_key` rows carried by promoted canonical rows, authoritatively upserts canonical events, and refreshes stored file states.
- Incremental merge-preserving conflict updates retain higher-priority `discovery_source` (and paired `session_id`), maximum token counters with recomputed `total_tokens`, non-default `model_code`, non-null IDs via `COALESCE`, and earliest non-null `event_timestamp`.
- Vectorized `UNNEST` upserts handle empty batches, all-`None` nullable columns, and legacy tables migrated via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS model_id BIGINT`.
- A run with no discovered databases preserves existing rows in the event table.
- A run where any database fails preserves both `antigravity_usage_events` and `antigravity_ingestion_files` unchanged.
- Counters and failed-path output correctly distinguish skipped, successful, and failed databases.
- Repeated successful runs are idempotent.

## 14. Validation Queries

```sql
-- Every persisted event has an allowed discovery source.
SELECT discovery_source, COUNT(*) AS event_count
FROM antigravity_usage_events
GROUP BY discovery_source
ORDER BY discovery_source;
```

```sql
-- Identity keys used as canonical event keys should remain unique.
SELECT event_key, COUNT(*) AS count
FROM antigravity_usage_events
GROUP BY event_key
HAVING count > 1;
```

```sql
-- Inspect canonical totals by model and source.
SELECT
    discovery_source,
    model_code,
    COUNT(*) AS event_count,
    SUM(input_tokens) AS input_tokens,
    SUM(output_tokens) AS output_tokens,
    SUM(reasoning_tokens) AS reasoning_tokens,
    SUM(cache_creation_tokens) AS cache_creation_tokens,
    SUM(cache_read_tokens) AS cache_read_tokens,
    SUM(total_tokens) AS total_tokens
FROM antigravity_usage_events
GROUP BY discovery_source, model_code
ORDER BY discovery_source, model_code;
```
