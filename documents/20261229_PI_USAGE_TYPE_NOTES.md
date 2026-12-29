# Pi `type: "usage"` Session Entries — Evaluation Notes (2026-12-29)

## Context

While investigating `pi-token-usage ingest` errors from `subagent-artifacts/`
debug transcripts (which are now excluded during discovery), we found that Pi's
session format also defines a top-level `type: "usage"` entry that the current
Pi ingestion pipeline does not read.

This document records where Pi usage data currently comes from, what
`type: "usage"` entries contain, what they could add, and the risks/trade-offs
of ingesting them.

Sources checked:

- Pi agent docs: `docs/session-format.md` (`UsageEntry`) and
  `docs/extensions.md` (`pi.appendUsage`).
- `pi-subagents` v0.91.0 package source (`src/shared/child-transcript.js`,
  `src/shared/utils.js`, `src/shared/artifacts.js`, `src/runs/...`).
- Current parser: `src/coding_agent_usage_monitors/pi_token_usage/ingestion/parser.py`.

---

## Current Usage Sources in `pi-token-usage`

Ingestion scans `~/.pi/agent/sessions/**/*.jsonl` (excluding
`subagent-artifacts/`) and extracts usage from two event shapes:

1. **`type: "message"` with `message.role == "assistant"`** —
   `_parse_message_event()` reads `message.usage` (`input`, `output`,
   `cacheRead`, `cacheWrite`, `totalTokens`, `cost`) plus `provider`, `model`,
   and `stopReason`. This is the primary source.
2. **`type: "branch_summary"` / `type: "compaction"` with `details.usage`** —
   `_parse_summarization_event()` reads extension-written summarization usage
   (e.g. from `summarization-usage.ts`).

Not currently read:

- Top-level `usage` on `compaction` / `branch_summary` entries (Pi's native
  summary usage field per `session-format.md`; distinct from `details.usage`).
- `type: "usage"` entries (this document).
- `usage` on non-assistant messages (e.g. `toolResult`), including residual
  subagent usage recorded there when `appendUsage` is unavailable.

### Subagent usage today

`pi-subagents` runs each child as a real Pi session. Child session files live
under the project's sessions directory but **outside** `subagent-artifacts/`:

```text
~/.pi/agent/sessions/--<encoded-cwd>--/
  <timestamp>_<parent-session-id>.jsonl          # parent session
  <parent-session-stem>/<run-id>/run-N/session.jsonl   # child session(s)
  subagent-artifacts/...                          # transcripts/debug artifacts (skipped)
```

Because `session.jsonl` is a normal Pi session file (header + assistant
messages with `usage`), child token usage is already captured by the current
ingestion. Child headers also carry `parentSession` pointing back to the parent
session file.

---

## What `type: "usage"` Entries Are

A top-level session entry written by extensions via `pi.appendUsage()`:

```json
{
  "type": "usage",
  "id": "f6g7h8i9",
  "parentId": "e5f6g7h8",
  "timestamp": "2024-12-03T14:08:00.000Z",
  "kind": "cache_warm",
  "provider": "anthropic",
  "model": "claude-sonnet-4-5",
  "usage": {
    "input": 0,
    "output": 0,
    "cacheRead": 50000,
    "cacheWrite": 0,
    "totalTokens": 50000,
    "cost": {"input": 0, "output": 0, "cacheRead": 0.015, "cacheWrite": 0, "total": 0.015}
  }
}
```

Key properties:

- Not part of LLM context; hidden from the conversation tree.
- Contributes to Pi's session token and cost totals.
- `kind` is an arbitrary string identifying the operation (e.g. `"cache_warm"`,
  `"subagent"`). Consumers should treat unknown kinds as normal usage.
- Entry has `id`/`parentId`/`timestamp`, so it fits the existing
  duplicate-id and checkpoint-based tail-ingestion model.

### `pi-subagents` specific behavior

- When a Pi host exposes `pi.appendUsage()`, `attributeChildUsage()` appends one
  `type: "usage"` entry to the **parent** session per child whose model resolves
  to `provider/model`:
  - `kind: "subagent"`
  - `note: "<agent> <runId>"`
  - `usage` via `toAgentToolUsage()`: only `total` cost is populated
    (`input`/`output`/`cacheRead`/`cacheWrite` cost fields are `0`).
- If `appendUsage` is unavailable (older Pi host), or the model lacks a
  `provider/model` slash, the usage is instead attached to the subagent
  `toolResult.usage` (unattributed residual), which the current parser also
  ignores.

---

## What New Information `type: "usage"` Could Provide

1. **Extension/background API usage not tied to assistant messages** — e.g.
   cache warming (`kind: "cache_warm"`) or other extensions using
   `pi.appendUsage()`. Currently invisible to `pi-token-usage`.
2. **Subagent usage whose child session file is not discoverable** —
   - children run in memory (`sessionEnabled: false`, in-process subagents),
   - children stored under a custom `sessionDir` or temp directory outside the
     scanned sessions root,
   - placed/remote runs where the child session is not on the local filesystem.
   In these cases, the parent session's `type: "usage"` entry is the only local
   record of that spend.
3. **Provider/model attribution** — the entry carries `provider` and `model`
   even when the child session log is absent. The `note` (`<agent> <runId>`)
   is an attribution hint, not a unique child identifier: `pi-subagents` can
   fall back to the enclosing run ID, so two children using the same agent can
   have identical notes even though their sessions are in different `run-N`
   directories.

---

## Main Risk: Double Counting

For the standard local `pi-subagents` flow, the same subagent spend exists in
two places:

- the child session file (`<parent-stem>/<run-id>/run-N/session.jsonl`)
  assistant `message.usage`, already ingested; and
- the parent session's `type: "usage"` entry with `kind: "subagent"`.

Ingesting both would double count subagent tokens and cost. Any implementation
must choose a canonical source and reconcile.

### Options

**Option A — ingest only non-`subagent` kinds**

- Parse `type: "usage"` entries but skip `kind: "subagent"` (and possibly any
  kind known to duplicate child sessions).
- Pros: zero double counting with existing child-session ingestion; adds
  `cache_warm`/other extension usage immediately.
- Cons: still misses subagent usage when the child session file is unavailable.

**Option B — ingest all kinds, skip duplicate child sessions**

- Parse all `type: "usage"` entries. Detect child session files via
  line-1 `parentSession` (points to the parent session file) and/or the
  `<parent-stem>/<run-id>/run-N/session.jsonl` path layout, and skip their
  assistant messages (or skip the child files entirely) when the parent session
  contains corresponding `kind: "subagent"` usage entries.
- Pros: complete coverage, including absent child session files.
- Cons: more complex discovery/dedup; requires reading and persisting session
  header `parentSession`; must handle partially missing usage entries
  (e.g. appendUsage failed for one child) and nested subagents.

**Option C — prefer child sessions, use `usage` entries only as fallback**

- Ingest child sessions as today; ingest a `kind: "subagent"` entry only when
  its corresponding child session is unavailable. Always ingest non-subagent
  kinds.
- Pros: avoids double counting while filling the main gap (missing child
  session logs).
- Cons: requires bookkeeping across ingestion runs; order of ingestion may
  matter unless matching uses the full set of discovered files.

Options B and C both need a child index or another reliable identifier that
links each parent usage entry to the correct child session. The parent session
path and `<agent> <runId>` note alone cannot disambiguate repeated agents in
one run.

Recommendation: start with **Option A** (small, safe, immediately useful for
non-assistant extension usage) and document the known subagent gap. Revisit
Option B/C if in-memory or remote subagent usage becomes material. Separately,
consider reading top-level `usage` on `compaction`/`branch_summary` and
`toolResult.usage`, which are independent of `type: "usage"`.

---

## Implementation Sketch (Option A baseline)

1. **Parser** (`pi_token_usage/ingestion/parser.py`)
   - Add `_parse_usage_event()` for `event_type == "usage"`:
     - Require `id`, `timestamp`, and `usage.input`/`usage.output` (same
       validation helpers as message events).
     - Read `provider`, `model`, optional `kind` and `note`.
     - Map `message_id = event["id"]`, `source_type = "usage"`,
       `parent_id = event.get("parentId")`, `stop_reason = None`.
     - Handle cost objects with missing/zero subfields via existing
       `_extract_cost()`.
     - Skip `kind == "subagent"` initially (Option A), with a code comment
       pointing to this document.
   - Dispatch `elif event_type == "usage":` in `parse_session_file()`.
2. **Schemas / repository**
   - `UsageEventRow` already fits (`source_type`, provider/model, usage tokens,
     cost). Decide whether to persist `kind`/`note`:
     - Option A-minimal: do not persist them; rely on `source_type = "usage"`.
     - Or add optional `usage_kind`/`note` columns (DuckDB
       `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`) for future analysis and
       dedup; update `repository.py` insert/upsert SQL and stats queries.
   - Keep `source_type` accepted by stats grouping (likely already generic).
3. **README / docs**
   - Update `README_PI.md` Event Log Parsing section to document `type: "usage"`
     handling and the `subagent` exclusion/duplication rule.
   - After deploying the parser change, run `pi-token-usage ingest --full-refresh`
     to backfill historical usage entries. Normal ingestion skips unchanged files
     and can filter out older entries in changed files via the session checkpoint.
     A full refresh bypasses both checks and leaves already-ingested rows intact.
4. **Tests** (`tests/pi_ingestion/`)
   - Parser: extracts `cache_warm` usage with provider/model/cost; skips
     `kind == "subagent"`; errors on missing `id`/`timestamp`/usage fields;
     duplicate id detection across `message` and `usage` entries.
   - Service/DB: ingests a parent session containing a `type: "usage"` entry and
     verifies one row persisted, idempotent tail behavior, and checkpoint
     compatibility.
   - Backfill regression: start with an already-ingested, unchanged session
     containing a `cache_warm` entry older than its checkpoint. Verify normal
     ingestion skips the file and `--full-refresh` adds the missing entry
     without duplicating existing rows.
   - Regression: parent `subagent` usage entry + child `session.jsonl` yields
     only the child session's rows (no double count).

---

## Open Questions

- Should `kind`/`note` be persisted in `pi_usage_events`, and if so, under which
  column names (`usage_kind`, `usage_note`)?
- Is `kind == "subagent"` the only kind that can duplicate child session logs,
  or can other extensions produce duplicate usage entries for sessions already
  discovered?
- Do we want to also handle top-level `usage` on `compaction`/`branch_summary`
  in the same change, or keep the scope focused on `type: "usage"`?
- Should `toolResult.usage` (fallback for unattributed subagent usage) be read
  instead of, or in addition to, `type: "usage"`?
