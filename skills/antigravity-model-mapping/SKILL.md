---
name: antigravity-model-mapping
description: "Identify numeric model_id-to-name mappings, placeholder aliases (model_placeholder_mN), display names, and canonical model_code updates for AntiGravity (agy) models by inspecting the agy CLI ELF/Go binary, local AntiGravity SQLite conversation databases, DuckDB usage tables, and live agy CLI commands. Use whenever: (1) unmapped model_placeholder_mN or antigravity-model-N codes appear in agy-token-usage stats or DuckDB, (2) a new AntiGravity model or agy CLI version is released and NUMERIC_MODEL_MAP, BASE_ALIASES, or pricing regexes need updating, or (3) auditing or reconstructing the model mapping in coding_agent_usage_monitors.antigravity_token_usage."
---

# AntiGravity Model Mapping

Identify and verify numeric `model_id` -> canonical `model_code` mappings for AntiGravity (`agy`), covering both static IDs compiled into the `agy` binary and dynamic placeholder IDs assigned by AntiGravity's backend gateways.

## How AntiGravity Model IDs Work

AntiGravity stores numeric `codeium_common_pb.Model` enum values in SQLite protobuf usage blobs:

- **IDs `< 1000`**: Named enum constants (e.g., `246` = `MODEL_GOOGLE_GEMINI_2_5_PRO`, `342` = `MODEL_OPENAI_GPT_OSS_120B_MEDIUM`). Unmapped IDs fall back to `antigravity-model-<id>`.
- **IDs `>= 1000`**: Placeholder enum constants `MODEL_PLACEHOLDER_M<N>` where **`model_id = 1000 + N`** (e.g., `1532` <-> `MODEL_PLACEHOLDER_M532`). Unmapped IDs fall back to `model_placeholder_m<N>`.

These `>= 1000` IDs come from **two** sources (across the 80 current entries in `parser.py`: 14 named `< 1000` enums + 52 static `>= 1000` IDs = 66 binary-recoverable IDs, plus 14 server-assigned `>= 1000` IDs):

1. **Built-in / Static CLI IDs** (compiled into the `agy` Go binary — 52 `>= 1000` IDs, or 66 of 80 total when including `< 1000` named enums): directly recoverable from the binary's protobuf enum, `defaultmodels` table, `defaultmodels.Gemini*` helpers, and `geminimodels` map.
2. **Server-Assigned / Gateway Placeholder IDs** (14 `>= 1000` IDs: `1251–1253`, `1322`, `1525–1528`, `1532–1535`, `1537`, `1668`): dynamically mapped by Cloud Code Assist / enterprise gateways. The `agy` binary still exposes their `Model` enum entries, family profile clusters (embedded JSON), display names (`codeassistclient`), and orchestrator slugs (`cli/backend`), while exact numeric ID confirmation comes from local SQLite conversation DBs or a live `agy` probe.

## Workflow

### Step 1: Identify Unmapped IDs and Recent Model Releases

Check for unmapped placeholders in local DuckDB / SQLite conversation databases and review recent `agy` releases:

```bash
# Scan local AntiGravity SQLite DBs and DuckDB for observed (model_id, slug, display_name) triples
uv run python skills/antigravity-model-mapping/scripts/inspect_local_antigravity_dbs.py \
  --duckdb ~/.local/share/coding-agent-token-monitors/token_usage.duckdb

# List newly announced models and effort tiers from the installed agy binary
agy changelog | head -n 60
```

> **Sandbox note:** Default conversation roots (`~/.gemini/antigravity*/conversations`) and the default DuckDB path live outside the workspace and may appear empty inside a restricted sandbox. If no databases are found, pass `--data-dir` / `--duckdb` explicitly or request host read access for that read-only inspection step.

### Step 2: Extract All Built-In Mappings from the `agy` CLI Binary

Run the bundled ELF/Go extractor (uses dynamic ELF relocations and Go `pclntab` lookup with **zero hardcoded addresses**, so it works across `agy` upgrades):

```bash
# Full extraction + diff against parser.py's NUMERIC_MODEL_MAP and BASE_ALIASES
uv run python skills/antigravity-model-mapping/scripts/extract_agy_binary_models.py --diff-parser

# Focused lookup for specific numeric model IDs (e.g., 1532 and 1537)
uv run python skills/antigravity-model-mapping/scripts/extract_agy_binary_models.py --id 1532 --id 1537

# Machine-readable JSON dump of all 6 binary sources
uv run python skills/antigravity-model-mapping/scripts/extract_agy_binary_models.py --json
```

The script extracts and cross-references **six** structures inside `agy` (default: `which agy`, typically `~/.local/bin/agy`):

1. **Protobuf `codeium_common_pb.Model` enum**: All `< 1000` named enums and `MODEL_PLACEHOLDER_M<N>` IDs (`1000 + N`).
2. **`defaultmodels` `.data` struct array**: Auto-discovers struct stride and field offsets via anchor slugs, yielding `(model_id, api_slug, display_name)` for Gemini 2.5/3/3.1/3.5/3.6, Claude 4/4.5/4.6/4.8/5.5, `ark-v4xs`, and `glm-5.2-fp8`.
3. **`defaultmodels.Gemini*` thinking-level helpers**: Disassembles/decodes every `defaultmodels.Gemini*` function (`1=low, 2=medium, 3=high, 7=xhigh`) to recover exact IDs for `Gemini 3.6/3.7/3.8 Flash` and `Gemini 4 Argon/Carbon/Hydrogen/Neon` (including `1071–1073` and any future `Gemini*` helpers).
4. **`geminimodels.map.init.*` parallel arrays**: Extracts the `map[string]Model` mapping canonical slugs (including `gemini-3.5-flash-lite` = `1198`, `gemini-3.7-flash-*`, `gemini-3.8-flash-*`, `gemini-4-*`) to numeric IDs.
5. **`codeassistclient.map.init.*` & `cli/backend.map.init.*`**: Extracts canonical `slug -> (base_slug, display_name)` tables (e.g., `gemini-3.5-flash-low -> Gemini 3.5 Flash (Medium)`) and orchestrator/alias mappings (e.g., `gemini-pro-orchestrator-g1-pro -> Orchestrator (Argon)`, `gemini-pro-orchestrator-neon -> Orchestrator (Neon)`).
6. **Embedded experiment-config JSON (`models` -> `model_profiles`)**: Reveals family profile clusters for server-assigned placeholder IDs (e.g., `M532–M535 -> M465` = Neon, `M525–M528 -> M432` = Hydrogen, `M322 -> M124` = 3.8 Flash, and `plan-execute-config` flags marking Orchestrators `M537` / `M668`).

If a future `agy` release changes Go compiler patterns or struct layouts and a section fails to extract, consult [references/binary-internals.md](references/binary-internals.md) for manual `objdump`/Python recovery procedures.

### Step 3: Resolve Server-Assigned / Dynamic Placeholder IDs

When an ID appears only as `MODEL_PLACEHOLDER_M<N>` in the `agy` binary (not in `defaultmodels` or `geminimodels`):

1. **Inspect local SQLite conversation databases (primary, authoritative)**:
   Every real turn writes both the numeric `model_id` and the enclosing string metadata in the same protobuf row:
   - `gen_metadata.data` -> `chat_model` (field `1`): numeric ID in field `3` and `ModelUsage` (field `4` -> field `1`, retries field `17` -> field `2` -> field `1`); raw slug in field `19`; human display name in field `21`.
   - `steps.metadata`: numeric ID in `model_info` (field `24` -> field `1`) and `ModelUsage` (field `9` -> field `1`, retries field `28` -> field `2` -> field `1`); raw slug in `model_info` field `12`; display name in `model_info` field `8`.
   Run `scripts/inspect_local_antigravity_dbs.py --id <N>` (or `--only-unmapped`) to read the exact `(model_id, primary_slug, display_name)` observed on disk.

2. **Probe a new model via live `agy` CLI (when no local session exists yet)**:
   Outside the sandbox (where `agy` can write to `~/.gemini/antigravity-cli` and reach the gateway):
   ```bash
   # List all models currently offered to the authenticated account
   agy models

   # Optional: run a minimal 1-turn probe for a newly offered model, then inspect the created DB
   agy -p --model "<model-slug-or-label>" --effort "<low|medium|high|xhigh|max>" "Reply with OK"
   uv run python skills/antigravity-model-mapping/scripts/inspect_local_antigravity_dbs.py --only-unmapped
   ```

3. **Cross-check with embedded JSON profile clusters and historical references**:
   - Check the profile cluster from Step 2 (`extract_agy_binary_models.py --id <N>`):
     - Shared profile with a built-in model confirms the exact family (e.g., `M532–M535` sharing `M465` with `1465–1468`).
     - Presence of `plan-execute-config` in `model_profiles[profile]` identifies an Orchestrator model (`M537`, `M667/M668/M681`).
   - Confirm display names and canonical slugs against `codeassistclient` and `cli/backend` tables from Step 2.
   - For retired historical gateway IDs no longer present in local SQLite DBs (such as `1251–1253` for `gemini-3.6-flash-*`), check upstream `ccusage` AntiGravity model tables or historical DuckDB backups in `cache/`.

### Step 4: Canonicalize and Update the Codebase

Before editing any file, read [references/codebase-update-checklist.md](references/codebase-update-checklist.md) for:

- Canonical `model_code` normalization rules (handling `@default`/`@YYYYMMDD`, legacy `claude-4[-.5]-*` vs `claude-{opus,sonnet}-4-*`, `1020` -> `gemini-3.5-flash-medium`, `1036`/`1037` -> `gemini-3.1-pro`, `Orchestrator (<Variant>)`, and excluding internal codenames/policies from `defaultmodels`).
- The exact files to update: `parser.py`, `stats/service.py`, `documents/TDD_ANTIGRAVITY_INGESTION.md`, `README_ANTIGRAVITY_CLI.md`, and unit tests.
- DuckDB backfill / re-ingestion steps (`scripts/one_time_scripts/backfill_antigravity_model_id.py` and `uv run agy-token-usage ingest --full-refresh`) and pre-submission checks (`ruff` + `pytest`).

## Bundled Resources

- [scripts/extract_agy_binary_models.py](scripts/extract_agy_binary_models.py): Dynamic ELF/Go extractor for all 6 model-mapping sources inside `agy`, plus `--diff-parser` verification against `parser.py`.
- [scripts/inspect_local_antigravity_dbs.py](scripts/inspect_local_antigravity_dbs.py): Read-only scanner for local AntiGravity SQLite conversation DBs and DuckDB usage tables.
- [references/codebase-update-checklist.md](references/codebase-update-checklist.md): Canonicalization conventions, file-by-file update checklist, and DuckDB re-normalization steps.
- [references/binary-internals.md](references/binary-internals.md): Low-level `agy` ELF/Go layout, manual fallback inspection commands, and full reconstruction matrix for all current `NUMERIC_MODEL_MAP` entries.
