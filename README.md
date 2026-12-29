# Coding Agent Token Monitor

CLI tools for monitoring token usage of coding agents. Currently supports Claude Code, OpenCode, Codex, Gemini, Pi, and AntiGravity.

(The Gemini tool is migrated from [ceshine/gemini-token-usage](https://github.com/ceshine/gemini-token-usage); this repository supersedes the original (now deprecated) project.)

## Supported Agent Monitors

This repository provides individual CLI tools for tracking, ingesting, and displaying token usage statistics for various coding agents:

| Coding Agent / Tool | Package / Command | Documentation |
| :--- | :--- | :--- |
| **Claude Code** | `claude-token-usage` | [Claude Code Usage Guide](./README_CLAUDE_CODE.md) |
| **OpenCode** | `opencode-token-usage` | [OpenCode Usage Guide](./README_OPENCODE.md) |
| **Codex** | `codex-token-usage` | [Codex Usage Guide](./README_CODEX.md) |
| **Gemini CLI** | `gemini-token-usage` | [Gemini CLI Usage Guide](./README_GEMINI_CLI.md) |
| **Pi** | `pi-token-usage` | [Pi Usage Guide](./README_PI.md) |
| **AntiGravity** | `agy-token-usage` | [AntiGravity Usage Guide](./README_ANTIGRAVITY_CLI.md) |

---

## Installation

1. Clone this repository:

```bash
git clone https://github.com/ceshine/ca-token-usage-monitors.git
cd ca-token-usage-monitors
```

2. Install `uv`:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

3. Sync dependencies:

```bash
uv sync --frozen
```

---

## Default Database Location

All agent monitors share a single DuckDB database by default:

- **Default path:** `~/.local/share/coding-agent-token-monitors/token_usage.duckdb`
- **XDG override:** `$XDG_DATA_HOME/coding-agent-token-monitors/token_usage.duckdb` when `XDG_DATA_HOME` is set
- **CLI override:** Pass `--database-path` / `-d` to any `ingest` or `stats` command to use a custom DuckDB file path.

---

## Release Notes

### 0.5.7

- **Pi Session Discovery:**
  - `pi-token-usage ingest` now skips `subagent-artifacts/` directories created by `pi-subagents`, so debug transcripts are no longer mistaken for session logs or reported as parse errors.

### 0.5.6

- **AntiGravity Stats `discovery_source` Filtering:**
  - Added repeatable and comma-separated `--source` / `--discovery-source` / `-s` options to `agy-token-usage stats` to filter aggregated daily usage and cost statistics by `discovery_source` (`default`, `cli`, `ide`, `acp`, `backup`, `config`, `env`).

### 0.5.5

- **New AntiGravity Model Mappings & Pricing Fallback:**
  - Added numeric ID (`1556`–`1559`), placeholder (`model_placeholder_m556`–`m559`), and display-name/alias mappings for `gemini-4-helium` (`high`, `medium`, `low`, `xhigh`), including versionless display names (e.g. `Gemini Helium (High)`) and `thinking` variants.
  - Extended Gemini pricing lookup to recognize `helium` variants and added a fallback from `google/gemini-4-helium` to `google/gemini-helium` while keeping the canonical pricing key when present in `models.dev`.
- **DuckDB Database Merging Script:**
  - Added `scripts/merge_dbs.py` to merge two token usage DuckDB databases from different machines into a fresh output file without mutating either input, with schema drift validation (plus lossless defaults for known historical migrations), per-tool merge/conflict rules, atomic swap with stale `.wal` cleanup on `--overwrite`, and `--yes` confirmation bypass for discarding secondary Gemini tables.
- **Documentation & Tooling:**
  - Centralized the shared default DuckDB location documentation in [Default Database Location](#default-database-location) and linked all six per-agent guides to it.
  - Added the `antigravity-model-mapping` skill (and `.agents/skills/antigravity-model-mapping` symlink) for discovering and auditing AntiGravity model ID mappings.

### 0.5.4

- **AntiGravity Incremental Ingestion & Vectorized DuckDB Upserts:**
  - Added DuckDB file-state bookkeeping (`antigravity_ingestion_files`) tracking `.db` files, optional SQLite `-wal` sidecars, and `discovery_source` so unchanged AntiGravity databases are skipped on normal runs (`databases_skipped_unchanged`).
  - Added `--full-refresh` to `agy-token-usage ingest` to bypass the file-state cache, perform full global deduplication, and remove superseded lower-precedence `event_key` rows (`provider:` / `message:`) while preserving unrelated historical events.
  - Replaced row-by-row DuckDB `executemany` upserts with vectorized `INSERT ... SELECT UNNEST(...) ON CONFLICT DO UPDATE` queries (using merge-preserving conflict rules on incremental runs and authoritative upserts on `--full-refresh`).

### 0.5.3

- **New AntiGravity Model Mappings & Pricing Normalization:**
  - Added numeric ID, placeholder, and display-name mappings for `gemini-4-neon` (`high`, `medium`, `low`, `xhigh`), `gemini-pro-orchestrator-neon` (`Orchestrator (Neon)`), and built-in `gemini-4-hydrogen` IDs (`1461`–`1464`).
  - Added explicit parenthesized orchestrator matching (`Orchestrator (Argon)` and `Orchestrator (Neon)`) and extended Gemini pricing lookup to recognize `neon` variants (while `Orchestrator (Neon)` mixes underlying models and reports `$0.000000`).

### 0.5.2

- **AntiGravity ACP Session Discovery & `GEMINI_HOME` Override:**
  - Added `~/.gemini/antigravity-acp/conversations/` (`"acp"` source) to `agy-token-usage` discovery alongside `"app"` and `"cli"`.
  - Added `GEMINI_HOME` environment variable support to override the `~/.gemini` base directory across all `antigravity*` roots (`app`, `cli`, and `acp`).
- **AntiGravity Anonymous Usage Deduplication & Model Normalization:**
  - Fixed overcounting of ACP `ModelUsage` events lacking explicit IDs (`response_id`, `provider_assigned_message_id`, `message_id`) by suppressing intra-row anonymous retry mirrors and deduplicating `gen_metadata` vs `steps` rows via `request_key`.
  - Added `"gemini-3.8-flash-n"` and `"gemini-4-argon-trial"` to `BASE_ALIASES`, and preferred effort-qualified model codes (e.g. `gemini-3.8-flash-high`) over unquantified codes while preserving canonical codes over human-readable display names.

### 0.5.1

- **New AntiGravity Model Mappings & Pricing Normalization:**
  - Added numeric ID, placeholder, and display-name mappings for `gemini-4-hydrogen` (`high`, `medium`, `low`, `xhigh`), `gemini-4-carbon` (`high`, `medium`, `low`), `gemini-pro-orchestrator-g1-pro` (`Orchestrator (Argon)`), `gemini-3.5-flash-lite`, and `gemini-3.8-flash-tiered`.
  - Updated Gemini pricing lookup to handle `-xhigh` and `-tiered` effort suffixes (while `Orchestrator (Argon)` mixes underlying models and reports `$0.000000`).
- **AntiGravity Usage Guide:**
  - Added [README_ANTIGRAVITY_CLI.md](./README_ANTIGRAVITY_CLI.md) and registered `agy-token-usage` in the supported agents overview.

### 0.5.0 (breaking)

- **AntiGravity Raw `model_id` Persistence & Upsert:**
  - Persists the raw numeric `model_id` (`BIGINT`) alongside `model_code` in `antigravity_usage_events`.
  - Replaces destructive full-table replacement during ingestion with transactional idempotent upsert (`INSERT ... ON CONFLICT (event_key) DO UPDATE`), ensuring historical events are preserved even if local SQLite session files are removed.
- **Run the Backfill Migration Script:**
  - After upgrading the tool, run the one-time backfill script to populate `model_id` and re-normalize placeholder `model_code` values on historical records:
    ```bash
    uv run python scripts/one_time_scripts/backfill_antigravity_model_id.py
    ```
  - A timestamped backup of the database is automatically created in `cache/<db_name>.YYMMDD-HHmm.duckdb` before applying updates.
  - You can test beforehand without committing changes by adding the `--dry-run` flag.

### 0.4.0 (breaking)

- **Requires DuckDB 2.0.** The `duckdb` dependency floor is raised from `1.4.4` to `2.0.0`.
- **Database files are not backward compatible.** DuckDB 2.0 writes a new on-disk storage format when it creates a database file (e.g., when compacting with `scripts/compact_db.py`). Versions 0.3.x and earlier, which ship DuckDB 1.x, fail to open such files with `IO Error: Trying to read a database file with version number 999`.
- **Upgrade every install that shares the database**, including copies installed via `uv tool install`:

  ```bash
  uv tool install --reinstall .
  ```

---

## Internal Workflows

### Pricing Data Collection

To provide accurate cost estimates, the tools fetch the latest model pricing and context window information from [models.dev](https://models.dev/).

*   **Source:** `https://models.dev/api.json`
*   **Caching:** The pricing data is cached locally (default: `~/.local/share/coding-agent-token-monitors/prices.json`) for 24 hours to reduce network requests and improve performance. An active internet connection is required to update this cache. You can override the cache location by setting the `PRICE_CACHE_PATH` environment variable.

---

## Acknowledgements

- The [AGENTS.md](./AGENTS.md) was adapted from the examples in this blog post: [Getting Good Results from Claude Code](https://www.dzombak.com/blog/2025/08/getting-good-results-from-claude-code/).
- This project uses the [models.dev API](https://models.dev/api.json) to retrieve model pricing and context window data for calculating token costs.
