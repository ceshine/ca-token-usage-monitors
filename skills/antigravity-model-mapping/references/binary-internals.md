# `agy` Binary Internals & Complete Mapping Reconstruction

## Table of Contents

- [ELF64 and Go Symbol Layout](#elf64-and-go-symbol-layout)
- [Six Binary Sources in `agy`](#six-binary-sources-in-agy)
- [Manual Fallback Inspection Commands](#manual-fallback-inspection-commands)
- [Complete Reconstruction Matrix (All 80 Current Entries)](#complete-reconstruction-matrix-all-80-current-entries)

## ELF64 and Go Symbol Layout

`~/.local/bin/agy` is a stripped, dynamically linked x86-64 PIE Go binary (`google3/third_party/jetski/...`):

- **Why direct pointer scans miss Go strings**: Because `agy` is PIE, string pointers inside `.data` and `.data.rel.ro` are zeroed in the file image and populated via `.rela.dyn` `R_X86_64_RELATIVE` (type `8`) entries (`r_offset -> r_addend`). Always resolve pointers through `.rela.dyn`.
- **Recovering Go function names on a stripped binary**:
  - `.gopclntab` is not a standalone section; instead `.go.module` stores Go's `runtime.firstmoduledata`.
  - `relocs[.go.module.vaddr]` points to the Go 1.20+ `pcHeader` (magic `0xfffffff1`, typically inside `.lrodata`).
  - `textStart` is the first pointer inside `.go.module` (`moduledata.minpc` / `moduledata.text`) pointing into `.text` (note: `.text.vaddr + 0x80`, not `.text.vaddr` itself).
  - Combining `textStart + entry_off` gives exact function bounds for every `google3/third_party/jetski/...` function.

## Six Binary Sources in `agy`

| # | Go Symbol / Binary Location | Data Layout | What It Yields |
| --- | --- | --- | --- |
| 1 | Embedded protobuf `EnumDescriptorProto` (`codeium_common_pb.Model`) | Repeated wire field `2` (`0x12`) starting 2 bytes before `\n\x11MODEL_UNSPECIFIED\x10\x00` | All `1690+` `(model_id -> enum_name)` pairs; directly names IDs `< 1000` (e.g., `246`, `281–342`) and confirms `model_id = 1000 + N` for `MODEL_PLACEHOLDER_M<N>`. |
| 2 | `jetski/models/defaults/defaultmodels.init` -> static array in `.data` | Contiguous `ModelInfo` structs (`stride = 0xf0` in agy 1.5.x): `uint32 model_id` at `+0x00`, Go `string` API slug at `+0x30`, optional Go `string` display name at `+0x88` | 64 static models: Gemini 2.5/3/3.1/3.5/3.6, Claude 4/4.5/4.6/4.8/5.5 (`1400–1407`), `1188` (`ark-v4xs`), `1250` (`glm-5.2-fp8`). |
| 3 | `jetski/models/defaults/defaultmodels.Gemini*` (`Gemini36Flash`, `Gemini37Flash`, `Gemini38Flash`, `Gemini4Argon`, `Gemini4Carbon`, `Gemini4Hydrogen`, `Gemini4Neon`, ...) | Either inline `cmp ecx, <level>; mov edx, <model_id>` (`1=low, 2=medium, 3=high`) OR `.rodata` `int32[7]` lookup table indexed by `thinking_level - 1` (`7=xhigh`) | Exact built-in IDs for every effort-tiered Gemini family, including `1071–1073` (`Gemini 3.6 Flash`) and `1461–1468` (`Hydrogen`/`Neon`). |
| 4 | `jetski/models/geminimodels/geminimodels.map.init.*` | Parallel `[N]int32` in `.rodata` and `[N]string` in `.data.rel.ro`, both loaded via RIP-relative `LEA` inside a `cmp rcx, N` loop | Complete `map[string]Model` for Gemini slugs, including `1198` (`gemini-3.5-flash-lite`), `1298–1301`, `1318–1320`, `1417–1468`. |
| 5 | `codeassistclient.map.init.*` & `jetski/cli/backend/backend.map.init.*` | `[N]string` <-> `[N]{string, string}` in `.data.rel.ro`, plus inline `mapassign_faststr` in `backend.map.init.{0,1}` | Canonical `slug -> (base_slug, display_name)` table (proves `gemini-3.5-flash-low` = `Gemini 3.5 Flash (Medium)`), plus Orchestrator labels (`gemini-pro-orchestrator-g1-pro` -> `Orchestrator (Argon)`, `gemini-pro-orchestrator-neon` -> `Orchestrator (Neon)`). |
| 6 | Embedded experiment-config JSON (`"model_profiles":` / `"models":`) | NUL-delimited JSON object in `.noptrdata` | Maps `MODEL_PLACEHOLDER_M<N>` to shared `model_profiles` (e.g., `M532–M535 -> M465`, `M525–M528 -> M432`, `M322 -> M124`) and flags Orchestrators via `"plan-execute-config"`. |

## Manual Fallback Inspection Commands

If a future `agy` update changes Go codegen or struct layouts so `extract_agy_binary_models.py` misses a table:

1. **Locate the function address from `.go.module` / `pclntab`**, then disassemble it directly with `objdump`:
   ```bash
   objdump -d -M intel --start-address=0x<ENTRY_PC> --stop-address=0x<END_PC> "$(which agy)"
   ```
2. **Search `.rodata` for newly added model strings** (useful right after `agy update`):
   ```bash
   strings -n 10 "$(which agy)" | grep -E '^(gemini-[3-9]|claude-(opus|sonnet|haiku)|Gemini [3-9]|Orchestrator \()' | sort -u
   ```
3. **Check `defaultmodels` struct stride** if `extract_defaultmodels_table` returns empty: find `.rela.dyn` entries in `.data` pointing to `"gemini-2.5-flash"` (`312`) and `"ark-v4xs"` (`1188`), subtract their addresses to inspect the new struct stride, and locate the `uint32(312)` / `uint32(1188)` offset relative to the slug pointer.
4. **Inspect newly released models in local SQLite DBs** using `scripts/inspect_local_antigravity_dbs.py --only-unmapped` (or raw `sqlite3` + protobuf decode of `gen_metadata.data` field `1` -> fields `3, 4, 19, 21` and `steps.metadata` fields `9, 24`).

## Complete Reconstruction Matrix (All 80 Current Entries)

Following `SKILL.md` reconstructs all **80** entries currently in `NUMERIC_MODEL_MAP`:

- **66 entries directly from the `agy` binary (`extract_agy_binary_models.py --diff-parser`)**:
  - **Named proto enums (`< 1000`, 14 IDs)**: `246`, `281`, `282`, `290`, `291`, `312`, `313`, `329`, `330`, `333`, `334`, `340`, `341`, `342`.
  - **`defaultmodels` `.data` table (`>= 1000`, 28 IDs)**: `1009`, `1011`, `1012`, `1018`, `1020`, `1021`, `1026`, `1035`, `1036`, `1037`, `1050`, `1059`, `1149`, `1187`, `1188`, `1196`, `1250`, `1254`, `1368`, `1377`, `1400–1407`.
  - **`defaultmodels.Gemini*` helpers + `geminimodels.map.init.*` (24 additional IDs)**: `1071–1073` (`Gemini36Flash`), `1198` (`gemini-3.5-flash-lite`), `1298–1300` (`Gemini37Flash`), `1318–1320` (`Gemini38Flash`), `1417–1419` (`Gemini4Argon`), `1427`/`1437`/`1438` (`Gemini4Carbon`), `1461–1464` (`Gemini4Hydrogen`), `1465–1468` (`Gemini4Neon`).
- **14 server-assigned / gateway placeholder entries** (identified via `inspect_local_antigravity_dbs.py` on real local conversation DBs, live `agy models` / `agy -p` probes, and cross-checked with `agy`'s embedded JSON profile clusters & `cli/backend.map.init.1`):
  - `1251–1253` (`gemini-3.6-flash-{high,medium,low}`): historical gateway IDs for Gemini 3.6 Flash (local DBs / DuckDB / upstream `ccusage`).
  - `1322` (`gemini-3.8-flash-tiered`): local SQLite DB (`gen_metadata` / `steps`); binary JSON links `M322 -> M124` (same profile as `1318–1320`).
  - `1525–1528` (`gemini-4-hydrogen-{high,medium,low,xhigh}`): local SQLite DB (`gen_metadata` / `steps`); binary JSON links `M525–M528 -> M432`.
  - `1532–1535` (`gemini-4-neon-{high,medium,low,xhigh}`): local SQLite DB (`gen_metadata` / `steps`); binary JSON links `M532–M535 -> M465` (same profile as built-in `1465–1468`).
  - `1537` (`gemini-pro-orchestrator-neon`): local SQLite DB (`Orchestrator (Neon)`); binary JSON flags `M537` with `plan-execute-config` and `cli/backend.map.init.1` provides slug `gemini-pro-orchestrator-neon`.
  - `1668` (`gemini-pro-orchestrator-g1-pro`): local SQLite DB (`Orchestrator (Argon)`); binary JSON links `M668 -> M667` (`plan-execute-config`) and `cli/backend.map.init.1` provides slug `gemini-pro-orchestrator-g1-pro`.
