"""Tests for AntiGravity ingestion service orchestration."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from datetime import UTC, datetime

import duckdb
import pytest

from tests.antigravity_ingestion.test_parser import (
    encode_bytes,
    encode_string,
    encode_model_usage,
)
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.schemas import UsageEventRow
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.service import IngestionService
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.repository import IngestionRepository

TS = datetime(2026, 6, 23, 10, 0, 0, tzinfo=UTC)


def _create_single_event_db(
    db_path: Path,
    *,
    input_tokens: int = 100,
    visible_output_tokens: int = 50,
    response_id: str | None = "r1",
    message_id: str | None = None,
    model_id: int = 312,
    raw_model_name: str = "gemini 2.5 flash",
    wal_mode: bool = False,
) -> None:
    """Create a minimal AntiGravity SQLite database with one gen_metadata row."""
    conn = sqlite3.connect(str(db_path))
    if wal_mode:
        conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
    usage = encode_model_usage(
        model_id=model_id,
        input_tokens=input_tokens,
        visible_output_tokens=visible_output_tokens,
        response_id=response_id,
        message_id=message_id,
    )
    chat = encode_bytes(4, usage) + encode_string(19, raw_model_name)
    conn.execute("INSERT INTO gen_metadata (idx, data) VALUES (1, ?)", [encode_bytes(1, chat)])
    conn.commit()
    conn.close()


def test_successful_ingestion_incremental_skip_and_full_refresh(tmp_path: Path) -> None:
    """Verify initial ingestion, incremental skipping on unchanged DB, and full_refresh bypass."""
    db_dir = tmp_path / "conversations"
    db_dir.mkdir()
    valid_db = db_dir / "session_good.db"
    _create_single_event_db(valid_db, response_id="r1")

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    counters1 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters1.databases_discovered == 1
    assert counters1.databases_skipped_unchanged == 0
    assert counters1.databases_parsed == 1
    assert counters1.databases_failed == 0
    assert counters1.raw_events_extracted == 1
    assert counters1.canonical_events_written == 1

    db_events1 = duck_conn.execute("SELECT event_key, model_code, model_id FROM antigravity_usage_events").fetchall()
    assert db_events1 == [("response:r1", "gemini-2.5-flash", 312)]

    # Second incremental run skips unchanged database while keeping events intact
    counters2 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters2.databases_discovered == 1
    assert counters2.databases_skipped_unchanged == 1
    assert counters2.databases_parsed == 0
    assert counters2.canonical_events_written == 0

    db_events2 = duck_conn.execute("SELECT event_key, model_code, model_id FROM antigravity_usage_events").fetchall()
    assert db_events2 == db_events1

    # Full refresh bypasses file-state cache and re-parses
    counters3 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)}, full_refresh=True)
    assert counters3.databases_discovered == 1
    assert counters3.databases_skipped_unchanged == 0
    assert counters3.databases_parsed == 1
    assert counters3.canonical_events_written == 1

    db_events3 = duck_conn.execute("SELECT event_key, model_code, model_id FROM antigravity_usage_events").fetchall()
    assert db_events3 == db_events1


def test_zero_event_database_persists_file_state_and_skips_next_run(tmp_path: Path) -> None:
    """Verify valid database with zero token-bearing events records file state and is skipped next run."""
    db_dir = tmp_path / "conversations"
    db_dir.mkdir()
    empty_db = db_dir / "session_empty.db"

    conn = sqlite3.connect(str(empty_db))
    conn.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
    conn.commit()
    conn.close()

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    counters1 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters1.databases_discovered == 1
    assert counters1.databases_skipped_unchanged == 0
    assert counters1.databases_parsed == 1
    assert counters1.canonical_events_written == 0
    assert str(empty_db.resolve()) in repo.get_all_file_states()

    counters2 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters2.databases_discovered == 1
    assert counters2.databases_skipped_unchanged == 1
    assert counters2.databases_parsed == 0
    assert counters2.canonical_events_written == 0


def test_incremental_detects_wal_append_without_modifying_main_db(tmp_path: Path) -> None:
    """Verify WAL-mode writes modifying only -wal trigger re-ingestion of only the changed DB."""
    db_dir = tmp_path / "conversations"
    db_dir.mkdir()
    wal_db = db_dir / "session_wal.db"
    cold_db = db_dir / "session_cold.db"

    _create_single_event_db(wal_db, response_id="r_wal_1", wal_mode=True)
    _create_single_event_db(cold_db, response_id="r_cold_1")

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    counters1 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters1.databases_parsed == 2
    assert counters1.canonical_events_written == 2

    # Open WAL writer with autocheckpoint disabled so writes only touch -wal, not .db
    db_stat_before = wal_db.stat()
    writer = sqlite3.connect(str(wal_db))
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        usage2 = encode_model_usage(model_id=312, input_tokens=200, visible_output_tokens=80, response_id="r_wal_2")
        chat2 = encode_bytes(4, usage2) + encode_string(19, "gemini 2.5 flash")
        writer.execute("INSERT INTO gen_metadata (idx, data) VALUES (2, ?)", [encode_bytes(1, chat2)])
        writer.commit()

        db_stat_after = wal_db.stat()
        wal_path = Path(f"{wal_db.resolve()}-wal")
        assert wal_path.exists()
        assert db_stat_after.st_size == db_stat_before.st_size
        assert db_stat_after.st_mtime == db_stat_before.st_mtime

        # Only wal_db should be re-parsed; cold_db is skipped
        counters2 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
        assert counters2.databases_discovered == 2
        assert counters2.databases_skipped_unchanged == 1
        assert counters2.databases_parsed == 1
        assert counters2.canonical_events_written == 2

        keys = [
            row[0] for row in duck_conn.execute("SELECT event_key FROM antigravity_usage_events ORDER BY 1").fetchall()
        ]
        assert keys == ["response:r_cold_1", "response:r_wal_1", "response:r_wal_2"]

        # Subsequent run with unchanged WAL skips both DBs
        counters3 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
        assert counters3.databases_skipped_unchanged == 2
        assert counters3.databases_parsed == 0
    finally:
        writer.close()


def test_discovery_source_change_triggers_reingestion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify discovery_source change re-parses DB and follows merge vs full_refresh priority rules."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    gemini_home = tmp_path / "gemini_home"
    cli_dir = gemini_home / "antigravity-cli" / "conversations"
    cli_dir.mkdir(parents=True)
    db_file = cli_dir / "session_src.db"
    _create_single_event_db(db_file, response_id="r_src")

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    # Run 1: ingest via ANTIGRAVITY_DATA_DIR -> discovery_source='env' (rank 7)
    c1 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(cli_dir)})
    assert c1.databases_parsed == 1
    assert duck_conn.execute("SELECT discovery_source FROM antigravity_usage_events").fetchone() == ("env",)

    # Run 2: ingest via GEMINI_HOME -> discovery_source='cli' (rank 2, higher priority)
    c2 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)})
    assert c2.databases_skipped_unchanged == 0
    assert c2.databases_parsed == 1
    assert duck_conn.execute("SELECT discovery_source FROM antigravity_usage_events").fetchone() == ("cli",)
    assert repo.get_all_file_states()[str(db_file.resolve())].discovery_source == "cli"

    # Run 3: back to ANTIGRAVITY_DATA_DIR ('env', lower priority) -> re-parses and updates file state,
    # while merge_on_conflict=True intentionally retains higher-priority 'cli' on canonical event.
    c3 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(cli_dir)})
    assert c3.databases_skipped_unchanged == 0
    assert c3.databases_parsed == 1
    assert repo.get_all_file_states()[str(db_file.resolve())].discovery_source == "env"
    assert duck_conn.execute("SELECT discovery_source FROM antigravity_usage_events").fetchone() == ("cli",)

    # Run 4: full_refresh=True authoritatively updates canonical discovery_source to 'env'
    c4 = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(cli_dir)}, full_refresh=True)
    assert c4.databases_parsed == 1
    assert duck_conn.execute("SELECT discovery_source FROM antigravity_usage_events").fetchone() == ("env",)


def test_incremental_cross_db_same_key_merge_preserves_priority_and_max_tokens(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify incremental cross-DB duplicate with same event_key retains higher priority and max tokens."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    gemini_home = tmp_path / "gemini_home"
    cli_dir = gemini_home / "antigravity-cli" / "conversations"
    backup_dir = gemini_home / "antigravity-backup" / "conversations"
    cli_dir.mkdir(parents=True)
    backup_dir.mkdir(parents=True)

    db_a = cli_dir / "session_a.db"
    _create_single_event_db(db_a, input_tokens=100, visible_output_tokens=50, response_id="r_shared")

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    c1 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)})
    assert c1.databases_parsed == 1

    # Lower-priority backup DB arrives later with larger input_tokens (200) and smaller output_tokens (10)
    db_b = backup_dir / "session_b.db"
    _create_single_event_db(db_b, input_tokens=200, visible_output_tokens=10, response_id="r_shared")

    c2 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)})
    assert c2.databases_discovered == 2
    assert c2.databases_skipped_unchanged == 1
    assert c2.databases_parsed == 1

    row = duck_conn.execute(
        "SELECT discovery_source, session_id, input_tokens, output_tokens, total_output_tokens, total_tokens "
        "FROM antigravity_usage_events WHERE event_key = 'response:r_shared'"
    ).fetchone()
    assert row == ("cli", "session_a", 200, 50, 50, 250)


def test_incremental_cross_db_merge_and_full_refresh_superseded_key_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify incremental cross-DB merge preserves priority/max tokens and full_refresh cleans superseded keys."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    gemini_home = tmp_path / "gemini_home"
    cli_dir = gemini_home / "antigravity-cli" / "conversations"
    backup_dir = gemini_home / "antigravity-backup" / "conversations"
    cli_dir.mkdir(parents=True)
    backup_dir.mkdir(parents=True)

    # DB A in higher-priority 'cli' root has only message_id='m1' and 100 input tokens
    db_a = cli_dir / "session_a.db"
    _create_single_event_db(db_a, input_tokens=100, visible_output_tokens=20, response_id=None, message_id="m1")

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    c1 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)})
    assert c1.databases_parsed == 1
    assert duck_conn.execute(
        "SELECT event_key, discovery_source, input_tokens FROM antigravity_usage_events"
    ).fetchall() == [("message:m1", "cli", 100)]

    # DB B arrives in lower-priority 'backup' root carrying both response_id='r1' and message_id='m1'
    db_b = backup_dir / "session_b.db"
    _create_single_event_db(db_b, input_tokens=150, visible_output_tokens=20, response_id="r1", message_id="m1")

    # Incremental run skips DB A and parses only DB B
    c2 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)})
    assert c2.databases_discovered == 2
    assert c2.databases_skipped_unchanged == 1
    assert c2.databases_parsed == 1
    keys_after_inc = [
        r[0] for r in duck_conn.execute("SELECT event_key FROM antigravity_usage_events ORDER BY 1").fetchall()
    ]
    assert keys_after_inc == ["message:m1", "response:r1"]

    # Full refresh globally merges DB A + DB B into response:r1 and deletes superseded message:m1
    c3 = service.ingest(override_env={"GEMINI_HOME": str(gemini_home)}, full_refresh=True)
    assert c3.databases_discovered == 2
    assert c3.databases_skipped_unchanged == 0
    assert c3.databases_parsed == 2
    assert c3.canonical_events_written == 1
    assert duck_conn.execute(
        "SELECT event_key, discovery_source, input_tokens, response_id, message_id FROM antigravity_usage_events"
    ).fetchall() == [("response:r1", "cli", 150, "r1", "m1")]


def test_no_discovered_databases_preserves_existing_rows(tmp_path: Path) -> None:
    """Verify run with zero discovered databases preserves pre-existing canonical rows."""
    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    repo.update_all_events(
        [
            UsageEventRow(
                event_key="old_key",
                discovery_source="cli",
                session_id="old",
                event_timestamp=TS,
                model_code="gemini-2.5-flash",
                model_id=312,
                provider_id=None,
                input_tokens=10,
                output_tokens=10,
                reasoning_tokens=0,
                total_output_tokens=10,
                cache_creation_tokens=0,
                cache_read_tokens=0,
                total_tokens=20,
                response_id=None,
                provider_assigned_message_id=None,
                message_id=None,
            )
        ]
    )

    service = IngestionService(repo)
    empty_dir = tmp_path / "empty_dir"
    empty_dir.mkdir()

    counters = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(empty_dir)})
    assert counters.databases_discovered == 0
    assert counters.databases_skipped_unchanged == 0
    assert counters.canonical_events_written == 0

    count_row = duck_conn.execute("SELECT COUNT(*) FROM antigravity_usage_events").fetchone()
    assert count_row is not None
    assert count_row[0] == 1


def test_failed_database_preserves_prior_tables(tmp_path: Path) -> None:
    """Verify a database failure leaves both antigravity_usage_events and antigravity_ingestion_files unchanged."""
    db_dir = tmp_path / "conversations"
    db_dir.mkdir()

    good_db = db_dir / "session_good.db"
    _create_single_event_db(good_db, response_id="r1")

    bad_db = db_dir / "session_bad.db"
    conn_bad = sqlite3.connect(str(bad_db))
    conn_bad.execute("CREATE TABLE wrong_table (id INT)")
    conn_bad.commit()
    conn_bad.close()

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)

    prior_row = UsageEventRow(
        event_key="prior_key",
        discovery_source="cli",
        session_id="prior",
        event_timestamp=TS,
        model_code="gemini-2.5-flash",
        provider_id=None,
        input_tokens=5,
        output_tokens=5,
        reasoning_tokens=0,
        total_output_tokens=5,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=10,
        response_id=None,
        provider_assigned_message_id=None,
        message_id=None,
    )
    repo.update_all_events([prior_row])

    service = IngestionService(repo)
    counters = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})

    assert counters.databases_discovered == 2
    assert counters.databases_parsed == 1
    assert counters.databases_failed == 1
    assert len(counters.failed_databases) == 1
    assert str(bad_db.resolve()) in counters.failed_databases[0]

    # Neither canonical events nor file states are modified on failure
    rows = duck_conn.execute("SELECT event_key FROM antigravity_usage_events").fetchall()
    assert rows == [("prior_key",)]
    assert repo.get_all_file_states() == {}


def test_wal_stat_oserror_recorded_as_per_database_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify non-FileNotFoundError OSError while statting -wal fails that DB and aborts persistence."""
    db_dir = tmp_path / "conversations"
    db_dir.mkdir()
    db_file = db_dir / "session_wal_err.db"
    _create_single_event_db(db_file, response_id="r_err")

    wal_path = Path(f"{db_file.resolve()}-wal")
    original_stat = Path.stat

    def _failing_stat(self: Path, *, follow_symlinks: bool = True) -> os.stat_result:
        if self == wal_path:
            raise PermissionError("Permission denied on -wal")
        return original_stat(self, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(Path, "stat", _failing_stat)

    duck_conn = duckdb.connect(":memory:")
    repo = IngestionRepository(duck_conn)
    service = IngestionService(repo)

    counters = service.ingest(override_env={"ANTIGRAVITY_DATA_DIR": str(db_dir)})
    assert counters.databases_discovered == 1
    assert counters.databases_parsed == 0
    assert counters.databases_failed == 1
    assert counters.failed_databases == [str(db_file.resolve())]
    assert duck_conn.execute("SELECT COUNT(*) FROM antigravity_usage_events").fetchone() == (0,)
    assert repo.get_all_file_states() == {}
