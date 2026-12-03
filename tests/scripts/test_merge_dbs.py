"""Unit and integration tests for scripts/merge_dbs.py."""

from __future__ import annotations

import hashlib
from uuid import UUID
from pathlib import Path

import duckdb
import pytest
from typer.testing import CliRunner

from scripts.merge_dbs import (
    APP,
    merge_databases,
    SchemaDriftError,
    MergeAbortedError,
)
from coding_agent_usage_monitors.pi_token_usage.ingestion.repository import (
    IngestionRepository as PiIngestionRepository,
)
from coding_agent_usage_monitors.codex_token_usage.ingestion.repository import (
    IngestionRepository as CodexIngestionRepository,
)
from coding_agent_usage_monitors.claude_token_usage.ingestion.repository import (
    IngestionRepository as ClaudeIngestionRepository,
)
from coding_agent_usage_monitors.gemini_token_usage.ingestion.repository import (
    IngestionRepository as GeminiIngestionRepository,
)
from coding_agent_usage_monitors.opencode_token_usage.ingestion.repository import (
    IngestionRepository as OpencodeIngestionRepository,
)
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.repository import (
    IngestionRepository as AntigravityIngestionRepository,
)

RUNNER = CliRunner()


def _init_repos(db_path: Path, tools: tuple[str, ...]) -> None:
    """Initialize schema for the requested tools in a DuckDB file."""
    repo_map = {
        "codex": CodexIngestionRepository,
        "claude": ClaudeIngestionRepository,
        "pi": PiIngestionRepository,
        "opencode": OpencodeIngestionRepository,
        "antigravity": AntigravityIngestionRepository,
        "gemini": GeminiIngestionRepository,
    }
    for tool in tools:
        repo = repo_map[tool](db_path)
        try:
            repo.ensure_schema()
        finally:
            repo.close()


def _sha256(path: Path) -> str:
    """Return SHA-256 hex digest of a file."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_happy_path_multi_machine_merge_all_active_tools(tmp_path: Path) -> None:
    """Disjoint rows across Codex, Claude, Pi, OpenCode, and AntiGravity merge cleanly without mutating inputs."""
    pref_db = tmp_path / "machine_a.duckdb"
    other_db = tmp_path / "machine_b.duckdb"
    out_db = tmp_path / "merged.duckdb"

    tools = ("codex", "claude", "pi", "opencode", "antigravity")
    _init_repos(pref_db, tools)
    _init_repos(other_db, tools)

    codex_s1 = str(UUID("11111111-1111-1111-1111-111111111111"))
    codex_s2 = str(UUID("22222222-2222-2222-2222-222222222222"))

    conn_a = duckdb.connect(str(pref_db))
    try:
        _ = conn_a.execute(
            f"""
            INSERT INTO codex_session_metadata VALUES
                ('{codex_s1}', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/work/a', '/a/codex1.jsonl', TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO codex_session_details VALUES
                ('{codex_s1}', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'gpt-5', NULL, 100, 60, 10, 30, 0, 100, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO codex_ingestion_files VALUES
                ('/a/codex1.jsonl', 100, TIMESTAMPTZ '2026-11-01 10:01:00+00', TIMESTAMPTZ '2026-11-01 10:05:00+00');

            INSERT INTO claude_session_metadata VALUES
                ('cs1', 'proj-a', 'slug-a', '/work/a', '1.0', '/a/claude1.jsonl', TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO claude_usage_events VALUES
                ('cs1', 'm1', 'r1', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'claude-sonnet-4-5', FALSE, NULL, 10, 20, 0, 0, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO claude_ingestion_files VALUES
                ('/a/claude1.jsonl', 200, TIMESTAMPTZ '2026-11-01 10:01:00+00', TIMESTAMPTZ '2026-11-01 10:05:00+00');

            INSERT INTO pi_session_metadata VALUES
                ('ps1', 1, '/work/a', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/a/pi1.jsonl', TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO pi_usage_events VALUES
                ('ps1', 'pm1', 'message', NULL, TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'anthropic', 'claude-sonnet-4-5', 'end_turn', 10, 20, 0, 0, 30, NULL, NULL, NULL, NULL, NULL, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO pi_ingestion_files VALUES
                ('/a/pi1.jsonl', 300, TIMESTAMPTZ '2026-11-01 10:01:00+00', TIMESTAMPTZ '2026-11-01 10:05:00+00');

            INSERT INTO opencode_sessions VALUES
                ('os1', 'op1', '/work/a', 'Title A', '/work/a', '1.0', TIMESTAMPTZ '2026-11-01 10:05:00+00', TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO opencode_message_usage VALUES
                ('om1', 'os1', 'op1', TIMESTAMPTZ '2026-11-01 10:01:00+00', TIMESTAMPTZ '2026-11-01 10:02:00+00', 'openai', 'gpt-5', 'build', 'code', 'stop', 10, 20, 0, 0, 0, 30, 0.01, 1000, TIMESTAMPTZ '2026-11-01 10:05:00+00');

            INSERT INTO antigravity_usage_events VALUES
                ('response:r1', 'default', 'ag-s1', TIMESTAMPTZ '2026-11-01 10:01:00+00', 'gemini-3-pro', 1037, 1, 10, 20, 5, 25, 0, 0, 35, 'r1', 'p1', 'm1', TIMESTAMPTZ '2026-11-01 10:05:00+00');
            INSERT INTO antigravity_ingestion_files VALUES
                ('/a/state.vscdb', 'default', 400, TIMESTAMPTZ '2026-11-01 10:01:00+00', 0, NULL, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            """
        )
    finally:
        conn_a.close()

    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            f"""
            INSERT INTO codex_session_metadata VALUES
                ('{codex_s2}', TIMESTAMPTZ '2026-11-02 10:00:00+00', '/work/b', '/b/codex2.jsonl', TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO codex_session_details VALUES
                ('{codex_s2}', TIMESTAMPTZ '2026-11-02 10:01:00+00', 1, 'gpt-5', NULL, 200, 120, 20, 60, 0, 200, TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO codex_ingestion_files VALUES
                ('/b/codex2.jsonl', 150, TIMESTAMPTZ '2026-11-02 10:01:00+00', TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO claude_session_metadata VALUES
                ('cs2', 'proj-b', 'slug-b', '/work/b', '1.0', '/b/claude2.jsonl', TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO claude_usage_events VALUES
                ('cs2', 'm2', 'r2', TIMESTAMPTZ '2026-11-02 10:01:00+00', 1, 'claude-sonnet-4-5', FALSE, NULL, 15, 25, 0, 0, TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO claude_ingestion_files VALUES
                ('/b/claude2.jsonl', 250, TIMESTAMPTZ '2026-11-02 10:01:00+00', TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO pi_session_metadata VALUES
                ('ps2', 1, '/work/b', TIMESTAMPTZ '2026-11-02 10:00:00+00', '/b/pi2.jsonl', TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO pi_usage_events VALUES
                ('ps2', 'pm2', 'message', NULL, TIMESTAMPTZ '2026-11-02 10:01:00+00', 1, 'anthropic', 'claude-sonnet-4-5', 'end_turn', 15, 25, 0, 0, 40, NULL, NULL, NULL, NULL, NULL, TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO pi_ingestion_files VALUES
                ('/b/pi2.jsonl', 350, TIMESTAMPTZ '2026-11-02 10:01:00+00', TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO opencode_sessions VALUES
                ('os2', 'op2', '/work/b', 'Title B', '/work/b', '1.0', TIMESTAMPTZ '2026-11-02 10:05:00+00', TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO opencode_message_usage VALUES
                ('om2', 'os2', 'op2', TIMESTAMPTZ '2026-11-02 10:01:00+00', TIMESTAMPTZ '2026-11-02 10:02:00+00', 'openai', 'gpt-5', 'build', 'code', 'stop', 15, 25, 0, 0, 0, 40, 0.02, 2000, TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO antigravity_usage_events VALUES
                ('response:r2', 'default', 'ag-s2', TIMESTAMPTZ '2026-11-02 10:01:00+00', 'gemini-3-pro', 1037, 1, 20, 30, 0, 30, 0, 0, 50, 'r2', 'p2', 'm2', TIMESTAMPTZ '2026-11-02 10:05:00+00');
            INSERT INTO antigravity_ingestion_files VALUES
                ('/b/state.vscdb', 'default', 450, TIMESTAMPTZ '2026-11-02 10:01:00+00', 0, NULL, TIMESTAMPTZ '2026-11-02 10:05:00+00');
            """
        )
    finally:
        conn_b.close()

    pref_hash_before = _sha256(pref_db)
    other_hash_before = _sha256(other_db)

    report = merge_databases(pref_db, other_db, out_db)

    assert report.warnings == []
    assert report.discarded_gemini_tables == {}
    assert _sha256(pref_db) == pref_hash_before
    assert _sha256(other_db) == other_hash_before

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        for merged_table in (
            "codex_session_metadata",
            "codex_session_details",
            "claude_session_metadata",
            "claude_usage_events",
            "pi_session_metadata",
            "pi_usage_events",
            "opencode_sessions",
            "opencode_message_usage",
            "antigravity_usage_events",
        ):
            row = conn_out.execute(f"SELECT COUNT(*) FROM {merged_table}").fetchone()
            assert row is not None and row[0] == 2, f"Expected 2 rows in {merged_table}"

        # Bookkeeping tables must contain only preferred_db's rows.
        assert conn_out.execute("SELECT session_file_path FROM codex_ingestion_files").fetchall() == [
            ("/a/codex1.jsonl",)
        ]
        assert conn_out.execute("SELECT session_file_path FROM claude_ingestion_files").fetchall() == [
            ("/a/claude1.jsonl",)
        ]
        assert conn_out.execute("SELECT session_file_path FROM pi_ingestion_files").fetchall() == [("/a/pi1.jsonl",)]
        assert conn_out.execute("SELECT database_path FROM antigravity_ingestion_files").fetchall() == [
            ("/a/state.vscdb",)
        ]
    finally:
        conn_out.close()


def test_conflict_resolution_codex_claude_pi_opencode(tmp_path: Path) -> None:
    """Verify immutable event DO NOTHING and timestamp-winning upsert (with preferred winning ties)."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    tools = ("codex", "claude", "pi", "opencode")
    _init_repos(pref_db, tools)
    _init_repos(other_db, tools)

    s_newer_other = str(UUID("11111111-1111-1111-1111-111111111111"))
    s_tie = str(UUID("22222222-2222-2222-2222-222222222222"))

    conn_a = duckdb.connect(str(pref_db))
    try:
        _ = conn_a.execute(
            f"""
            -- Codex metadata: s_newer_other is older in pref; s_tie has equal ingested_at.
            INSERT INTO codex_session_metadata VALUES
                ('{s_newer_other}', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/pref/old', '/pref/1.jsonl', TIMESTAMPTZ '2026-11-01 10:00:00+00'),
                ('{s_tie}', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/pref/tie', '/pref/2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            -- Codex immutable event duplicate: preferred wins.
            INSERT INTO codex_session_details VALUES
                ('{s_newer_other}', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'pref-model', NULL, 100, 60, 10, 30, 0, 100, TIMESTAMPTZ '2026-11-01 10:05:00+00');

            -- Claude metadata & immutable event
            INSERT INTO claude_session_metadata VALUES
                ('c-newer', 'pref-old', NULL, NULL, NULL, '/pref/c1.jsonl', TIMESTAMPTZ '2026-11-01 10:00:00+00'),
                ('c-tie', 'pref-tie', NULL, NULL, NULL, '/pref/c2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO claude_usage_events VALUES
                ('c-newer', 'm1', 'r1', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'pref-claude', FALSE, NULL, 10, 20, 0, 0, TIMESTAMPTZ '2026-11-01 10:05:00+00');

            -- Pi metadata & immutable event
            INSERT INTO pi_session_metadata VALUES
                ('p-newer', 1, '/pref/old', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/pref/p1.jsonl', TIMESTAMPTZ '2026-11-01 10:00:00+00'),
                ('p-tie', 1, '/pref/tie', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/pref/p2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO pi_usage_events VALUES
                ('p-newer', 'pm1', 'message', NULL, TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'anthropic', 'pref-pi', 'end_turn', 10, 20, 0, 0, 30, NULL, NULL, NULL, NULL, NULL, TIMESTAMPTZ '2026-11-01 10:05:00+00');

            -- OpenCode sessions (updated_at) and message usage (source_time_updated_ms)
            INSERT INTO opencode_sessions VALUES
                ('o-newer', 'op1', '/pref', 'Old Title', '/pref', '1.0', TIMESTAMPTZ '2026-11-01 10:00:00+00', TIMESTAMPTZ '2026-11-01 10:00:00+00'),
                ('o-tie', 'op1', '/pref', 'Pref Tie', '/pref', '1.0', TIMESTAMPTZ '2026-11-01 12:00:00+00', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO opencode_message_usage VALUES
                ('om-newer', 'o-newer', 'op1', TIMESTAMPTZ '2026-11-01 10:01:00+00', NULL, 'openai', 'old-model', 'build', 'code', 'stop', 10, 20, 0, 0, 0, 30, 0.01, 1000, TIMESTAMPTZ '2026-11-01 10:05:00+00'),
                ('om-tie', 'o-tie', 'op1', TIMESTAMPTZ '2026-11-01 10:01:00+00', NULL, 'openai', 'pref-tie-model', 'build', 'code', 'stop', 10, 20, 0, 0, 0, 30, 0.01, 2000, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            """
        )
    finally:
        conn_a.close()

    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            f"""
            INSERT INTO codex_session_metadata VALUES
                ('{s_newer_other}', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/other/newer', '/other/1.jsonl', TIMESTAMPTZ '2026-11-02 10:00:00+00'),
                ('{s_tie}', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/other/tie', '/other/2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO codex_session_details VALUES
                ('{s_newer_other}', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'other-model', NULL, 100, 999, 10, 30, 0, 999, TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO claude_session_metadata VALUES
                ('c-newer', 'other-newer', NULL, NULL, NULL, '/other/c1.jsonl', TIMESTAMPTZ '2026-11-02 10:00:00+00'),
                ('c-tie', 'other-tie', NULL, NULL, NULL, '/other/c2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO claude_usage_events VALUES
                ('c-newer', 'm1', 'r1', TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'other-claude', FALSE, NULL, 999, 999, 0, 0, TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO pi_session_metadata VALUES
                ('p-newer', 1, '/other/newer', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/other/p1.jsonl', TIMESTAMPTZ '2026-11-02 10:00:00+00'),
                ('p-tie', 1, '/other/tie', TIMESTAMPTZ '2026-11-01 10:00:00+00', '/other/p2.jsonl', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO pi_usage_events VALUES
                ('p-newer', 'pm1', 'message', NULL, TIMESTAMPTZ '2026-11-01 10:01:00+00', 1, 'anthropic', 'other-pi', 'end_turn', 999, 999, 0, 0, 1998, NULL, NULL, NULL, NULL, NULL, TIMESTAMPTZ '2026-11-02 10:05:00+00');

            INSERT INTO opencode_sessions VALUES
                ('o-newer', 'op1', '/other', 'Newer Title', '/other', '1.1', TIMESTAMPTZ '2026-11-02 10:00:00+00', TIMESTAMPTZ '2026-11-02 10:00:00+00'),
                ('o-tie', 'op1', '/other', 'Other Tie', '/other', '1.1', TIMESTAMPTZ '2026-11-01 12:00:00+00', TIMESTAMPTZ '2026-11-01 12:00:00+00');
            INSERT INTO opencode_message_usage VALUES
                ('om-newer', 'o-newer', 'op1', TIMESTAMPTZ '2026-11-01 10:01:00+00', TIMESTAMPTZ '2026-11-01 10:02:00+00', 'openai', 'newer-model', 'build', 'code', 'stop', 50, 60, 0, 0, 0, 110, 0.05, 5000, TIMESTAMPTZ '2026-11-02 10:05:00+00'),
                ('om-tie', 'o-tie', 'op1', TIMESTAMPTZ '2026-11-01 10:01:00+00', NULL, 'openai', 'other-tie-model', 'build', 'code', 'stop', 99, 99, 0, 0, 0, 198, 0.09, 2000, TIMESTAMPTZ '2026-11-02 10:05:00+00');
            """
        )
    finally:
        conn_b.close()

    _ = merge_databases(pref_db, other_db, out_db)

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        # Codex
        assert dict(
            conn_out.execute("SELECT CAST(session_id AS VARCHAR), cwd FROM codex_session_metadata").fetchall()
        ) == {s_newer_other: "/other/newer", s_tie: "/pref/tie"}
        assert conn_out.execute("SELECT model_code, input_tokens FROM codex_session_details").fetchall() == [
            ("pref-model", 60)
        ]

        # Claude
        assert dict(conn_out.execute("SELECT session_id, project_name FROM claude_session_metadata").fetchall()) == {
            "c-newer": "other-newer",
            "c-tie": "pref-tie",
        }
        assert conn_out.execute("SELECT model_code, input_tokens FROM claude_usage_events").fetchall() == [
            ("pref-claude", 10)
        ]

        # Pi
        assert dict(conn_out.execute("SELECT session_id, cwd FROM pi_session_metadata").fetchall()) == {
            "p-newer": "/other/newer",
            "p-tie": "/pref/tie",
        }
        assert conn_out.execute("SELECT model_code, input_tokens FROM pi_usage_events").fetchall() == [("pref-pi", 10)]

        # OpenCode
        assert dict(conn_out.execute("SELECT session_id, session_title FROM opencode_sessions").fetchall()) == {
            "o-newer": "Newer Title",
            "o-tie": "Pref Tie",
        }
        assert dict(conn_out.execute("SELECT message_id, model_code FROM opencode_message_usage").fetchall()) == {
            "om-newer": "newer-model",
            "om-tie": "pref-tie-model",
        }
    finally:
        conn_out.close()


def test_antigravity_merge_preserving_upsert_and_superseded_cleanup(tmp_path: Path) -> None:
    """Verify AntiGravity merge-preserving conflict rules and superseded lower-precedence key cleanup."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("antigravity",))
    _init_repos(other_db, ("antigravity",))

    conn_a = duckdb.connect(str(pref_db))
    try:
        _ = conn_a.execute(
            """
            INSERT INTO antigravity_usage_events VALUES
                -- Same event_key in both: pref has lower-priority source ('backup' prio 5) and default model_code,
                -- higher input_tokens, NULL response_id, later timestamp.
                ('response:shared', 'backup', 'sess-backup', TIMESTAMPTZ '2026-11-01 10:05:00+00',
                 'gemini-internal-model', NULL, NULL,
                 100, 10, 5, 15, 2, 3, 120,
                 NULL, 'prov-pref', NULL, TIMESTAMPTZ '2026-11-01 10:10:00+00'),
                -- Tie on source priority ('cli' in both): preferred session_id and model_code win.
                ('response:tie', 'cli', 'sess-pref-tie', TIMESTAMPTZ '2026-11-01 10:05:00+00',
                 'gemini-3-pro', 1037, 1,
                 10, 10, 0, 10, 0, 0, 20,
                 'tie', NULL, NULL, TIMESTAMPTZ '2026-11-01 10:10:00+00'),
                -- Lower-precedence message: row in pref that will be superseded by response: row in other.
                ('message:msg-superseded', 'cli', 'sess-old', TIMESTAMPTZ '2026-11-01 09:00:00+00',
                 'gemini-3-pro', 1037, 1,
                 50, 10, 0, 10, 0, 0, 60,
                 NULL, NULL, 'msg-superseded', TIMESTAMPTZ '2026-11-01 09:05:00+00');
            """
        )
    finally:
        conn_a.close()

    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            """
            INSERT INTO antigravity_usage_events VALUES
                -- Higher-priority source ('default' priority 1 < 'backup' priority 5),
                -- real model_code, higher output_tokens, earlier timestamp, fills NULLs.
                ('response:shared', 'default', 'sess-default', TIMESTAMPTZ '2026-11-01 10:00:00+00',
                 'claude-sonnet-4-5', 2001, 2,
                 80, 40, 10, 50, 1, 20, 151,
                 'shared', 'prov-other', 'msg-other', TIMESTAMPTZ '2026-11-01 10:12:00+00'),
                -- Tie on source priority ('cli' in both): preferred must win.
                ('response:tie', 'cli', 'sess-other-tie', TIMESTAMPTZ '2026-11-01 10:05:00+00',
                 'other-model', 9999, 2,
                 10, 10, 0, 10, 0, 0, 20,
                 'tie', NULL, NULL, TIMESTAMPTZ '2026-11-01 10:10:00+00'),
                -- Promoted response: row that supersedes message:msg-superseded from pref.
                ('response:resp-promoted', 'default', 'sess-new', TIMESTAMPTZ '2026-11-01 09:00:00+00',
                 'gemini-3-pro', 1037, 1,
                 50, 10, 0, 10, 0, 0, 60,
                 'resp-promoted', 'prov-promoted', 'msg-superseded', TIMESTAMPTZ '2026-11-01 09:10:00+00');
            """
        )
    finally:
        conn_b.close()

    _ = merge_databases(pref_db, other_db, out_db)

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        keys = [
            row[0]
            for row in conn_out.execute("SELECT event_key FROM antigravity_usage_events ORDER BY event_key").fetchall()
        ]
        assert keys == ["response:resp-promoted", "response:shared", "response:tie"]

        row = conn_out.execute(
            """
            SELECT
                discovery_source,
                session_id,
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
            FROM antigravity_usage_events
            WHERE event_key = 'response:shared'
            """
        ).fetchone()
        assert row == (
            "default",
            "sess-default",
            "claude-sonnet-4-5",
            2001,
            2,
            100,
            40,
            10,
            50,
            2,
            20,
            172,  # 100 + 2 + 20 + 50
            "shared",
            "prov-pref",  # preferred non-null preserved
            "msg-other",  # filled from other
        )

        tie_row = conn_out.execute(
            "SELECT session_id, model_code, model_id FROM antigravity_usage_events WHERE event_key = 'response:tie'"
        ).fetchone()
        assert tie_row == ("sess-pref-tie", "gemini-3-pro", 1037)
    finally:
        conn_out.close()


def test_bookkeeping_fallback_when_preferred_lacks_tool(tmp_path: Path) -> None:
    """When preferred DB has no tables for a tool, other DB's bookkeeping table is copied as fallback."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    _init_repos(other_db, ("codex", "claude"))

    conn_a = duckdb.connect(str(pref_db))
    try:
        _ = conn_a.execute(
            """
            INSERT INTO codex_ingestion_files VALUES
                ('/pref/codex.jsonl', 100, TIMESTAMPTZ '2026-11-01 10:00:00+00', TIMESTAMPTZ '2026-11-01 10:00:00+00');
            """
        )
    finally:
        conn_a.close()

    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            """
            INSERT INTO codex_ingestion_files VALUES
                ('/other/codex.jsonl', 200, TIMESTAMPTZ '2026-11-02 10:00:00+00', TIMESTAMPTZ '2026-11-02 10:00:00+00');
            INSERT INTO claude_ingestion_files VALUES
                ('/other/claude.jsonl', 300, TIMESTAMPTZ '2026-11-02 10:00:00+00', TIMESTAMPTZ '2026-11-02 10:00:00+00');
            """
        )
    finally:
        conn_b.close()

    _ = merge_databases(pref_db, other_db, out_db)

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        assert conn_out.execute("SELECT session_file_path FROM codex_ingestion_files").fetchall() == [
            ("/pref/codex.jsonl",)
        ]
        assert conn_out.execute("SELECT session_file_path FROM claude_ingestion_files").fetchall() == [
            ("/other/claude.jsonl",)
        ]
    finally:
        conn_out.close()


def test_gemini_preferred_only_no_prompt(tmp_path: Path) -> None:
    """When only preferred DB has Gemini tables, they are copied without invoking confirmation."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("gemini",))
    _init_repos(other_db, ("codex",))

    proj_id = str(UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"))
    conn_a = duckdb.connect(str(pref_db))
    try:
        _ = conn_a.execute(
            f"""
            INSERT INTO gemini_ingestion_sources (project_id, jsonl_file_path) VALUES ('{proj_id}', '/pref/g.jsonl');
            INSERT INTO gemini_usage_events VALUES
                ('{proj_id}', TIMESTAMPTZ '2026-11-01 10:00:00+00', 'gemini-2.5-pro', 10, 0, 20, 5, 35, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            """
        )
    finally:
        conn_a.close()

    called = False

    def _should_not_be_called(_pref: dict[str, int], _other: dict[str, int]) -> bool:
        nonlocal called
        called = True
        return False

    report = merge_databases(pref_db, other_db, out_db, confirm_discard_gemini=_should_not_be_called)

    assert not called
    assert report.discarded_gemini_tables == {}
    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        assert conn_out.execute("SELECT COUNT(*) FROM gemini_ingestion_sources").fetchone() == (1,)
        assert conn_out.execute("SELECT COUNT(*) FROM gemini_usage_events").fetchone() == (1,)
    finally:
        conn_out.close()


@pytest.mark.parametrize("pref_has_gemini", [True, False])
def test_gemini_other_present_confirmation_abort_and_proceed(tmp_path: Path, pref_has_gemini: bool) -> None:
    """When other DB has Gemini tables, callback receives counts; False aborts, True discards other's Gemini."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex", "gemini") if pref_has_gemini else ("codex",))
    _init_repos(other_db, ("codex", "gemini"))

    if pref_has_gemini:
        pref_proj = str(UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"))
        conn_a = duckdb.connect(str(pref_db))
        try:
            _ = conn_a.execute(
                f"""
                INSERT INTO gemini_ingestion_sources (project_id, jsonl_file_path) VALUES ('{pref_proj}', '/pref/g.jsonl');
                INSERT INTO gemini_usage_events VALUES
                    ('{pref_proj}', TIMESTAMPTZ '2026-11-01 10:00:00+00', 'gemini-2.5-pro', 10, 0, 20, 5, 35, TIMESTAMPTZ '2026-11-01 10:05:00+00');
                """
            )
        finally:
            conn_a.close()

    other_proj = str(UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"))
    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            f"""
            INSERT INTO gemini_ingestion_sources (project_id, jsonl_file_path) VALUES ('{other_proj}', '/other/g.jsonl');
            INSERT INTO gemini_usage_events VALUES
                ('{other_proj}', TIMESTAMPTZ '2026-11-02 10:00:00+00', 'gemini-2.5-pro', 99, 0, 99, 0, 198, TIMESTAMPTZ '2026-11-02 10:05:00+00'),
                ('{other_proj}', TIMESTAMPTZ '2026-11-02 11:00:00+00', 'gemini-2.5-pro', 50, 0, 50, 0, 100, TIMESTAMPTZ '2026-11-02 11:05:00+00');
            """
        )
    finally:
        conn_b.close()

    observed: list[tuple[dict[str, int], dict[str, int]]] = []

    def _decline(pref_c: dict[str, int], other_c: dict[str, int]) -> bool:
        observed.append((pref_c, other_c))
        return False

    with pytest.raises(MergeAbortedError):
        _ = merge_databases(pref_db, other_db, out_db, confirm_discard_gemini=_decline)

    assert not out_db.exists()
    assert len(observed) == 1
    expected_pref = {"gemini_ingestion_sources": 1, "gemini_usage_events": 1} if pref_has_gemini else {}
    assert observed[0] == (expected_pref, {"gemini_ingestion_sources": 1, "gemini_usage_events": 2})

    report = merge_databases(pref_db, other_db, out_db, confirm_discard_gemini=lambda _p, _o: True)
    assert report.discarded_gemini_tables == {"gemini_ingestion_sources": 1, "gemini_usage_events": 2}
    assert out_db.exists()

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        tables = {
            row[0]
            for row in conn_out.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if pref_has_gemini:
            assert "gemini_usage_events" in tables
            assert conn_out.execute("SELECT jsonl_file_path FROM gemini_ingestion_sources").fetchall() == [
                ("/pref/g.jsonl",)
            ]
            assert conn_out.execute("SELECT COUNT(*) FROM gemini_usage_events").fetchone() == (1,)
        else:
            assert "gemini_ingestion_sources" not in tables
            assert "gemini_usage_events" not in tables
    finally:
        conn_out.close()


def test_schema_migration_missing_pi_source_type_and_antigravity_model_id(tmp_path: Path) -> None:
    """Older DBs missing pi_usage_events.source_type or antigravity_usage_events.model_id merge with warnings."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("pi", "antigravity"))

    # Create pre-migration tables in other_db without source_type and model_id.
    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            """
            CREATE TABLE pi_usage_events (
                session_id VARCHAR NOT NULL,
                message_id VARCHAR NOT NULL,
                parent_id VARCHAR,
                event_timestamp TIMESTAMPTZ NOT NULL,
                event_line_number BIGINT NOT NULL,
                provider_code VARCHAR,
                model_code VARCHAR,
                stop_reason VARCHAR,
                input_tokens BIGINT NOT NULL,
                output_tokens BIGINT NOT NULL,
                cache_read_tokens BIGINT NOT NULL DEFAULT 0,
                cache_write_tokens BIGINT NOT NULL DEFAULT 0,
                total_tokens BIGINT,
                pi_reported_cost_input_usd DOUBLE,
                pi_reported_cost_output_usd DOUBLE,
                pi_reported_cost_cache_read_usd DOUBLE,
                pi_reported_cost_cache_write_usd DOUBLE,
                pi_reported_cost_total_usd DOUBLE,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (session_id, message_id)
            );
            INSERT INTO pi_usage_events VALUES
                ('ps-old', 'pm-old', NULL, TIMESTAMPTZ '2026-11-01 10:00:00+00', 1, 'anthropic', 'claude-sonnet-4-5', 'end_turn', 10, 20, 0, 0, 30, NULL, NULL, NULL, NULL, NULL, TIMESTAMPTZ '2026-11-01 10:05:00+00');

            CREATE TABLE antigravity_usage_events (
                event_key VARCHAR PRIMARY KEY,
                discovery_source VARCHAR NOT NULL,
                session_id VARCHAR NOT NULL,
                event_timestamp TIMESTAMPTZ,
                model_code VARCHAR NOT NULL,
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
            INSERT INTO antigravity_usage_events VALUES
                ('response:old', 'cascade_pb', 'ag-old', TIMESTAMPTZ '2026-11-01 10:00:00+00', 'gemini-3-pro', 1, 10, 20, 0, 20, 0, 0, 30, 'old', NULL, NULL, TIMESTAMPTZ '2026-11-01 10:05:00+00');
            """
        )
    finally:
        conn_b.close()

    report = merge_databases(pref_db, other_db, out_db)

    assert len(report.warnings) == 2
    assert any("source_type" in w for w in report.warnings)
    assert any("model_id" in w for w in report.warnings)

    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        assert conn_out.execute("SELECT source_type FROM pi_usage_events WHERE session_id = 'ps-old'").fetchone() == (
            "message",
        )
        assert conn_out.execute(
            "SELECT model_id FROM antigravity_usage_events WHERE event_key = 'response:old'"
        ).fetchone() == (None,)
    finally:
        conn_out.close()


def test_schema_drift_unknown_table_fails_fast(tmp_path: Path) -> None:
    """Unknown table in either DB raises SchemaDriftError before creating output_db."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    _init_repos(other_db, ("codex",))

    conn = duckdb.connect(str(other_db))
    try:
        _ = conn.execute("CREATE TABLE mystery_table (id INTEGER)")
    finally:
        conn.close()

    with pytest.raises(SchemaDriftError, match="mystery_table"):
        _ = merge_databases(pref_db, other_db, out_db)
    assert not out_db.exists()


def test_schema_drift_extra_column_fails_fast(tmp_path: Path) -> None:
    """Extra unknown column in a known table raises SchemaDriftError."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    _init_repos(other_db, ("codex",))

    conn = duckdb.connect(str(pref_db))
    try:
        _ = conn.execute("ALTER TABLE codex_session_metadata ADD COLUMN extra_col VARCHAR")
    finally:
        conn.close()

    with pytest.raises(SchemaDriftError, match="extra_col"):
        _ = merge_databases(pref_db, other_db, out_db)
    assert not out_db.exists()


def test_schema_drift_missing_required_column_fails_fast(tmp_path: Path) -> None:
    """Missing non-migrated required column raises SchemaDriftError."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    conn = duckdb.connect(str(other_db))
    try:
        _ = conn.execute(
            """
            CREATE TABLE codex_ingestion_files (
                session_file_path VARCHAR PRIMARY KEY,
                file_size_bytes BIGINT NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
    finally:
        conn.close()

    with pytest.raises(SchemaDriftError, match="file_mtime"):
        _ = merge_databases(pref_db, other_db, out_db)
    assert not out_db.exists()


def test_schema_drift_column_type_mismatch_fails_fast(tmp_path: Path) -> None:
    """Column data type mismatch raises SchemaDriftError."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    conn = duckdb.connect(str(other_db))
    try:
        _ = conn.execute(
            """
            CREATE TABLE codex_ingestion_files (
                session_file_path VARCHAR PRIMARY KEY,
                file_size_bytes VARCHAR NOT NULL,
                file_mtime TIMESTAMPTZ NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
    finally:
        conn.close()

    with pytest.raises(SchemaDriftError, match="file_size_bytes"):
        _ = merge_databases(pref_db, other_db, out_db)
    assert not out_db.exists()


def test_cli_notice_overwrite_path_safety_and_yes_flag(tmp_path: Path) -> None:
    """Verify CLI startup notice, --overwrite handling, path collision checks, and --yes flag."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"

    _init_repos(pref_db, ("codex",))
    _init_repos(other_db, ("codex", "gemini"))

    other_proj = str(UUID("cccccccc-cccc-cccc-cccc-cccccccccccc"))
    conn_b = duckdb.connect(str(other_db))
    try:
        _ = conn_b.execute(
            "INSERT INTO gemini_ingestion_sources (project_id, jsonl_file_path) VALUES (?, '/other/g.jsonl')",
            [other_proj],
        )
    finally:
        conn_b.close()

    # Same file passed for both inputs fails fast.
    same_res = RUNNER.invoke(APP, [str(pref_db), str(pref_db), str(out_db)])
    assert same_res.exit_code != 0
    assert "different machines" in same_res.output

    # Output matching an input fails fast.
    overlap_res = RUNNER.invoke(APP, [str(pref_db), str(other_db), str(pref_db)])
    assert overlap_res.exit_code != 0

    # --yes bypasses the Gemini confirmation prompt and succeeds.
    ok_res = RUNNER.invoke(APP, [str(pref_db), str(other_db), str(out_db), "--yes"])
    assert ok_res.exit_code == 0, ok_res.output
    assert "different machines" in ok_res.output
    assert out_db.exists()

    # Existing output_db without --overwrite fails.
    exists_res = RUNNER.invoke(APP, [str(pref_db), str(other_db), str(out_db), "--yes"])
    assert exists_res.exit_code != 0

    # With --overwrite replaces cleanly.
    overwrite_res = RUNNER.invoke(APP, [str(pref_db), str(other_db), str(out_db), "--overwrite", "--yes"])
    assert overwrite_res.exit_code == 0, overwrite_res.output


def test_overwrite_removes_stale_wal_and_rejects_directory_output(tmp_path: Path) -> None:
    """Verify --overwrite removes any stale output .wal file and rejects an existing directory."""
    pref_db = tmp_path / "pref.duckdb"
    other_db = tmp_path / "other.duckdb"
    out_db = tmp_path / "out.duckdb"
    out_dir = tmp_path / "existing_dir"
    out_dir.mkdir()

    _init_repos(pref_db, ("codex",))
    _init_repos(other_db, ("codex",))

    # Passing a directory as output_db fails fast even with overwrite=True.
    with pytest.raises(ValueError, match="directory"):
        _ = merge_databases(pref_db, other_db, out_dir, overwrite=True)

    # Create an existing output_db with a corrupt/stale sibling .wal file.
    _init_repos(out_db, ("codex",))
    stale_wal = out_db.with_name(f"{out_db.name}.wal")
    _ = stale_wal.write_bytes(b"corrupt-stale-wal-bytes")
    assert stale_wal.exists()

    _ = merge_databases(pref_db, other_db, out_db, overwrite=True)

    assert not stale_wal.exists()
    conn_out = duckdb.connect(str(out_db), read_only=True)
    try:
        assert conn_out.execute("SELECT COUNT(*) FROM codex_session_metadata").fetchone() == (0,)
    finally:
        conn_out.close()
