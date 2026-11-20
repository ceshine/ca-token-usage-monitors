# Codebase Update Checklist for AntiGravity Model Mappings

## Table of Contents

- [Canonical Naming Rules](#canonical-naming-rules)
- [Files to Update](#files-to-update)
- [DuckDB Re-Normalization](#duckdb-re-normalization)
- [Verification Commands](#verification-commands)

## Canonical Naming Rules

When translating raw `agy` binary slugs / display names into `NUMERIC_MODEL_MAP` and `BASE_ALIASES`:

1. **Gemini effort-qualified families** (`3.6/3.7/3.8 Flash`, `4 Argon/Carbon/Hydrogen/Neon`, and future Gemini 4+ families):
   - Format: `gemini-<version>-<variant>-<effort>`, lowercase hyphenated (e.g., `gemini-4-neon-xhigh`, `gemini-4-hydrogen-high`, `gemini-3.8-flash-tiered`).
   - Efforts: `xhigh`, `high`, `medium`, `low`, `extra-low`, `tiered`.
   - Always add **both** built-in IDs (from `defaultmodels.Gemini*` / `geminimodels.map.init.*`, e.g., `1465–1468`) **and** server-assigned IDs (from SQLite DBs / gateway, e.g., `1532–1535`) to `NUMERIC_MODEL_MAP` and their corresponding `"model_placeholder_m<id - 1000>"` entries to `BASE_ALIASES`.
2. **Gemini special cases in the current mapping**:
   - `246` (`gemini-2.5-pro-windsurf` in `defaultmodels`, `gemini-2.5-pro` in `geminimodels`) -> `gemini-2.5-pro`.
   - `313`, `329` (`gemini-2.5-flash-1p-thoughts`, enum `MODEL_GOOGLE_GEMINI_2_5_FLASH_THINKING[_TOOLS]`) -> `gemini-2.5-flash-thinking`.
   - `1020` (`gemini-3.5-flash-low` in `defaultmodels`, explicitly mapped to `Gemini 3.5 Flash (Medium)` in `codeassistclient` and `cli/backend.map.init.0`) -> `gemini-3.5-flash-medium`.
   - `1036`, `1037` (`gemini-3.1-pro-low-thinking` / `gemini-api:/models/snowball`, display `Gemini 3.1 Pro` / `Gemini 3.1 Pro (High)`) -> both collapse to `gemini-3.1-pro`.
   - Exclude internal codenames, policy URIs, and debug targets from `defaultmodels` (e.g., `nemosreef`, `horizondawn`, `policy://...`, `evergreen://...`, `gemini-2.5-pro-windsurf-debug`) unless observed in actual user usage events.
3. **Claude families**:
   - Legacy Claude 4 / 4.5 `< 1000` IDs (`281–282`, `290–291`, `333–334`, `340–341`) keep version-first canonical names (`claude-4-sonnet`, `claude-4-opus`, `claude-4.5-sonnet`, `claude-4.5-haiku`) for historical compatibility (`stats/service.py` converts them via `_CLAUDE_VERSION_FIRST_PATTERN`).
   - Modern Claude `>= 1000` IDs (`1011–1012`, `1026`, `1035`, `1254`, `1368`, `1377`, `1400–1407`) use family-first canonical names with `@default` / `@YYYYMMDD` stripped: `claude-opus-4-5`, `claude-opus-4-6`, `claude-sonnet-4-6`, `claude-opus-4-8`, `claude-opus-5-5`, `claude-sonnet-5-5`, and effort suffixes `-low`, `-medium`, `-high`, `-max`.
   - Add raw `@default` / `@YYYYMMDD` slugs to `BASE_ALIASES` so raw-string fallbacks normalize identically.
4. **Orchestrator models** (`plan-execute-config` in `agy` JSON profiles, listed in `cli/backend.map.init.1`):
   - Keep canonical slugs like `gemini-pro-orchestrator-g1-pro` (`1668`, `Orchestrator (Argon)`) and `gemini-pro-orchestrator-neon` (`1537`, `Orchestrator (Neon)`).
   - Register parenthesized display variants in `ORCHESTRATOR_VARIANT_MAP` (matched before `(` stripping).
   - Do **not** strip effort suffixes or assign synthetic pricing; orchestrators blend multiple underlying models and intentionally report `$0.000000` cost.
5. **Non-Gemini / non-Claude models**:
   - Use exact lowercased slug (`gpt-oss-120b-medium`, `ark-v4xs`, `glm-5.2-fp8`). `resolve_pricing_model_name()` returns `None` for non-Gemini/non-Claude families.

## Files to Update

Check and update each of the following files consistently (refer to commits `c7780be`, `2d4285a`, and `0dacff7` as templates):

1. **`src/coding_agent_usage_monitors/antigravity_token_usage/ingestion/parser.py`**:
   - Add numeric IDs to `NUMERIC_MODEL_MAP` (kept sorted ascending by numeric ID).
   - Add `"model_placeholder_m<N>"` entries to `BASE_ALIASES` for every new ID `>= 1000`.
   - Add human base display aliases (e.g., `"gemini 4 <variant>"`, `"gemini 4 <variant> thinking"`) and any raw internal slugs (e.g., `@default`, `-trial`, `-n`) to `BASE_ALIASES`.
   - Extend `EFFORT_REGEX` (new Gemini variant or effort keyword), `CLAUDE_EFFORT_REGEX` (new Claude family/effort), or `ORCHESTRATOR_VARIANT_MAP` (new Orchestrator variant) as needed.
   - If a brand-new effort suffix is introduced, also update `_EFFORT_SUFFIXES` in `parser.py`.

2. **`src/coding_agent_usage_monitors/antigravity_token_usage/stats/service.py`**:
   - Update `_GEMINI_EFFORT_MODEL_PATTERN` if a new Gemini variant (e.g., `neon`, `helium`) or effort suffix (e.g., `xhigh`, `tiered`) was added so pricing lookups strip the suffix to `google/gemini-<version>-<variant>`.
   - Update `_CLAUDE_EFFORT_MODEL_PATTERN` if a new Claude effort suffix was added.

3. **`documents/TDD_ANTIGRAVITY_INGESTION.md`**:
   - Update Section 9.2:
     - Numeric ID -> canonical name table
     - Parenthesized alias pattern block
     - Base aliases table
     - Orchestrator cost-estimation note (if a new Orchestrator variant was added)

4. **`README_ANTIGRAVITY_CLI.md`**:
   - Update the "Cost calculation" section if a new reasoning-effort suffix or mixed-model Orchestrator variant was added.

5. **Unit Tests**:
   - `tests/antigravity_ingestion/test_normalization.py`: add assertions for every new `model_placeholder_m<N>`, parenthesized effort display name, orchestrator display name, and base alias.
   - `tests/antigravity_stats/test_service.py`: add `resolve_pricing_model_name(...)` assertions for every new model family/variant.

## DuckDB Re-Normalization

After updating `parser.py`, existing rows already persisted in DuckDB with `model_placeholder_m<N>` or `antigravity-model-<N>` can be upgraded without re-reading deleted SQLite files:

```bash
# Preview changes safely without modifying DuckDB
uv run python scripts/one_time_scripts/backfill_antigravity_model_id.py --dry-run

# Apply backfill (automatically backs up DuckDB into cache/ first)
uv run python scripts/one_time_scripts/backfill_antigravity_model_id.py

# Or, if all source SQLite databases are still on disk, run a full refresh:
uv run agy-token-usage ingest --full-refresh
```

## Verification Commands

Always run before finishing:

```bash
uv run --frozen ruff check .
uv run --frozen ruff format --check .
uv run pytest tests/antigravity_ingestion tests/antigravity_stats tests/antigravity_cli
uv run pytest
```
