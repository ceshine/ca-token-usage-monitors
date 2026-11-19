"""Tests for AntiGravity DuckDB ingestion repository."""

from __future__ import annotations

from datetime import UTC, datetime

import duckdb

from coding_agent_usage_monitors.common.database import parse_db_timestamp
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.schemas import (
    UsageEventRow,
    IngestionFileState,
)
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.repository import (
    IngestionRepository,
    _collect_superseded_keys,
)

TS = datetime(2026, 6, 23, 10, 0, 0, tzinfo=UTC)
TS_EARLIER = datetime(2026, 6, 23, 9, 30, 0, tzinfo=UTC)
TS_LATER = datetime(2026, 6, 23, 10, 30, 0, tzinfo=UTC)


def test_ensure_schema_and_update_all_events() -> None:
    """Verify ensure_schema creates tables and update_all_events performs transactional upsert."""
    conn = duckdb.connect(":memory:")
    repo = IngestionRepository(conn)

    row1 = UsageEventRow(
        event_key="response:resp1",
        discovery_source="cli",
        session_id="session1",
        event_timestamp=TS,
        model_code="gemini-2.5-flash",
        model_id=312,
        provider_id=3,
        input_tokens=100,
        output_tokens=50,
        reasoning_tokens=0,
        total_output_tokens=50,
        cache_creation_tokens=10,
        cache_read_tokens=5,
        total_tokens=165,
        response_id="resp1",
        provider_assigned_message_id=None,
        message_id=None,
    )

    repo.update_all_events([row1])

    tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
    assert {"antigravity_usage_events", "antigravity_ingestion_files"}.issubset(tables)

    rows = conn.execute("SELECT event_key, model_code, model_id, total_tokens FROM antigravity_usage_events").fetchall()
    assert len(rows) == 1
    assert rows[0] == ("response:resp1", "gemini-2.5-flash", 312, 165)

    # Upsert with empty list preserves existing rows
    repo.update_all_events([])
    rows_after_empty = conn.execute("SELECT COUNT(*) FROM antigravity_usage_events").fetchone()
    assert rows_after_empty is not None
    assert rows_after_empty[0] == 1

    # Upsert with updated row1 (model_id=None preserves existing model_id via COALESCE) and new row2
    row1_updated = UsageEventRow(
        event_key="response:resp1",
        discovery_source="default",
        session_id="session1",
        event_timestamp=TS,
        model_code="gemini-2.5-flash",
        model_id=None,
        provider_id=3,
        input_tokens=120,
        output_tokens=60,
        reasoning_tokens=0,
        total_output_tokens=60,
        cache_creation_tokens=10,
        cache_read_tokens=5,
        total_tokens=195,
        response_id="resp1",
        provider_assigned_message_id=None,
        message_id=None,
    )
    row2 = UsageEventRow(
        event_key="response:resp2",
        discovery_source="cli",
        session_id="session2",
        event_timestamp=TS,
        model_code="gemini-4-argon-medium",
        model_id=1418,
        provider_id=24,
        input_tokens=200,
        output_tokens=80,
        reasoning_tokens=20,
        total_output_tokens=100,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=300,
        response_id="resp2",
        provider_assigned_message_id=None,
        message_id=None,
    )
    repo.update_all_events([row1_updated, row2])

    all_rows = conn.execute(
        "SELECT event_key, discovery_source, model_code, model_id, total_tokens "
        "FROM antigravity_usage_events ORDER BY event_key"
    ).fetchall()
    assert all_rows == [
        ("response:resp1", "default", "gemini-2.5-flash", 312, 195),
        ("response:resp2", "cli", "gemini-4-argon-medium", 1418, 300),
    ]

    repo.close()


def test_legacy_table_schema_alter_on_update_all_events() -> None:
    """Verify legacy table without model_id receives the column via ensure_schema and preserves old rows."""
    conn = duckdb.connect(":memory:")
    conn.execute(
        """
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
        """
    )
    conn.execute(
        """
INSERT INTO antigravity_usage_events (
    event_key, discovery_source, session_id, event_timestamp, model_code, provider_id,
    input_tokens, output_tokens, reasoning_tokens, total_output_tokens,
    cache_creation_tokens, cache_read_tokens, total_tokens
) VALUES
    ('legacy_key', 'cli', 'legacy_session', '2026-11-01T00:00:00Z', 'gemini-2.5-flash', 3, 10, 5, 0, 5, 0, 0, 15);
        """
    )

    repo = IngestionRepository(conn)
    new_row = UsageEventRow(
        event_key="new_key",
        discovery_source="cli",
        session_id="new_session",
        event_timestamp=TS,
        model_code="gemini-4-argon-medium",
        model_id=1418,
        provider_id=24,
        input_tokens=50,
        output_tokens=25,
        reasoning_tokens=0,
        total_output_tokens=25,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=75,
        response_id="new_key",
        provider_assigned_message_id=None,
        message_id=None,
    )
    repo.update_all_events([new_row])

    rows = conn.execute(
        "SELECT event_key, model_code, model_id FROM antigravity_usage_events ORDER BY event_key"
    ).fetchall()
    assert rows == [
        ("legacy_key", "gemini-2.5-flash", None),
        ("new_key", "gemini-4-argon-medium", 1418),
    ]
    repo.close()


def test_file_states_roundtrip_and_all_none_nullable_columns() -> None:
    """Verify vectorized UNNEST upserts handle all-None nullable columns and WAL present/absent file states."""
    conn = duckdb.connect(":memory:")
    repo = IngestionRepository(conn)

    event_all_nulls = UsageEventRow(
        event_key="fallback:/tmp/a.db:gen_metadata:1:primary",
        discovery_source="cli",
        session_id="a",
        event_timestamp=TS,
        model_code="gemini-internal-model",
        model_id=None,
        provider_id=None,
        input_tokens=10,
        output_tokens=5,
        reasoning_tokens=0,
        total_output_tokens=5,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=15,
        response_id=None,
        provider_assigned_message_id=None,
        message_id=None,
    )
    state_with_wal = IngestionFileState(
        database_path="/tmp/a.db",
        discovery_source="cli",
        file_size_bytes=4096,
        file_mtime=TS,
        wal_size_bytes=1024,
        wal_mtime=TS_LATER,
    )
    state_without_wal = IngestionFileState(
        database_path="/tmp/b.db",
        discovery_source="ide",
        file_size_bytes=8192,
        file_mtime=TS_EARLIER,
        wal_size_bytes=None,
        wal_mtime=None,
    )

    repo.persist_ingestion_batch(
        events=[event_all_nulls],
        file_states=[state_with_wal, state_without_wal],
        merge_on_conflict=True,
    )

    loaded = repo.get_all_file_states()
    assert loaded == {
        "/tmp/a.db": state_with_wal,
        "/tmp/b.db": state_without_wal,
    }

    # Update state_with_wal after checkpoint (WAL removed)
    state_checkpointed = IngestionFileState(
        database_path="/tmp/a.db",
        discovery_source="default",
        file_size_bytes=8192,
        file_mtime=TS_LATER,
        wal_size_bytes=None,
        wal_mtime=None,
    )
    repo.persist_ingestion_batch(events=[], file_states=[state_checkpointed], merge_on_conflict=True)
    loaded_after = repo.get_all_file_states()
    assert loaded_after["/tmp/a.db"] == state_checkpointed
    assert loaded_after["/tmp/b.db"] == state_without_wal
    repo.close()


def test_merge_on_conflict_preserves_dedupe_invariants() -> None:
    """Verify incremental merge_on_conflict=True preserves priority, max tokens, model, IDs, and earliest ts."""
    conn = duckdb.connect(":memory:")
    repo = IngestionRepository(conn)

    initial = UsageEventRow(
        event_key="response:r1",
        discovery_source="cli",
        session_id="cli_sess",
        event_timestamp=TS_LATER,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=100,
        output_tokens=50,
        reasoning_tokens=20,
        total_output_tokens=70,
        cache_creation_tokens=10,
        cache_read_tokens=500,
        total_tokens=680,
        response_id="r1",
        provider_assigned_message_id=None,
        message_id="m1",
    )
    repo.persist_ingestion_batch(events=[initial], file_states=[], merge_on_conflict=True)

    # Lower-priority source ('backup') with default model, earlier timestamp, some larger counters, and provider_id=None
    incoming_lower = UsageEventRow(
        event_key="response:r1",
        discovery_source="backup",
        session_id="backup_sess",
        event_timestamp=TS_EARLIER,
        model_code="gemini-internal-model",
        model_id=999,
        provider_id=None,
        input_tokens=150,
        output_tokens=30,
        reasoning_tokens=40,
        total_output_tokens=90,
        cache_creation_tokens=0,
        cache_read_tokens=600,
        total_tokens=840,
        response_id=None,
        provider_assigned_message_id="p1",
        message_id=None,
    )
    repo.persist_ingestion_batch(events=[incoming_lower], file_states=[], merge_on_conflict=True)

    row = conn.execute(
        """
SELECT
    discovery_source, session_id, CAST(event_timestamp AS VARCHAR),
    model_code, model_id, provider_id,
    input_tokens, output_tokens, reasoning_tokens, total_output_tokens,
    cache_creation_tokens, cache_read_tokens, total_tokens,
    response_id, provider_assigned_message_id, message_id
FROM antigravity_usage_events
WHERE event_key = 'response:r1'
        """
    ).fetchone()
    assert row is not None
    assert row[0] == "cli"
    assert row[1] == "cli_sess"
    assert parse_db_timestamp(row[2]) == TS_EARLIER
    assert row[3] == "gemini-4-neon-high"
    assert row[4] == 1467
    assert row[5] == 24
    assert row[6:13] == (150, 50, 40, 90, 10, 600, 850)
    assert row[13:16] == ("r1", "p1", "m1")

    # Higher-priority source ('default') wins discovery_source and session_id, while keeping TS_EARLIER
    incoming_higher = UsageEventRow(
        event_key="response:r1",
        discovery_source="default",
        session_id="default_sess",
        event_timestamp=TS_LATER,
        model_code="gemini-4-neon-high",
        model_id=None,
        provider_id=3,
        input_tokens=10,
        output_tokens=10,
        reasoning_tokens=0,
        total_output_tokens=10,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=20,
        response_id="r1",
        provider_assigned_message_id=None,
        message_id=None,
    )
    repo.persist_ingestion_batch(events=[incoming_higher], file_states=[], merge_on_conflict=True)

    updated = conn.execute(
        "SELECT discovery_source, session_id, CAST(event_timestamp AS VARCHAR), model_id, total_tokens "
        "FROM antigravity_usage_events WHERE event_key = 'response:r1'"
    ).fetchone()
    assert updated is not None
    assert updated[0] == "default"
    assert updated[1] == "default_sess"
    assert parse_db_timestamp(updated[2]) == TS_EARLIER
    assert updated[3] == 1467
    assert updated[4] == 850

    # Merging when existing timestamp is NULL preserves the incoming non-null timestamp via COALESCE
    conn.execute("UPDATE antigravity_usage_events SET event_timestamp = NULL WHERE event_key = 'response:r1'")
    repo.persist_ingestion_batch(events=[incoming_higher], file_states=[], merge_on_conflict=True)
    ts_after_null = conn.execute(
        "SELECT CAST(event_timestamp AS VARCHAR) FROM antigravity_usage_events WHERE event_key = 'response:r1'"
    ).fetchone()
    assert ts_after_null is not None
    assert parse_db_timestamp(ts_after_null[0]) == TS_LATER
    repo.close()


def test_full_refresh_authoritative_upsert_deletes_superseded_keys() -> None:
    """Verify merge_on_conflict=False removes superseded lower-precedence keys and preserves unrelated rows."""
    conn = duckdb.connect(":memory:")
    repo = IngestionRepository(conn)

    orphan_message = UsageEventRow(
        event_key="message:m1",
        discovery_source="cli",
        session_id="s1",
        event_timestamp=TS,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=100,
        output_tokens=20,
        reasoning_tokens=0,
        total_output_tokens=20,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=120,
        response_id=None,
        provider_assigned_message_id=None,
        message_id="m1",
    )
    orphan_provider = UsageEventRow(
        event_key="provider:p1",
        discovery_source="ide",
        session_id="s1",
        event_timestamp=TS,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=50,
        output_tokens=10,
        reasoning_tokens=0,
        total_output_tokens=10,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=60,
        response_id=None,
        provider_assigned_message_id="p1",
        message_id="m1",
    )
    unrelated_historical = UsageEventRow(
        event_key="response:hist",
        discovery_source="cli",
        session_id="old_session",
        event_timestamp=TS_EARLIER,
        model_code="gemini-3.8-flash-high",
        model_id=1318,
        provider_id=24,
        input_tokens=200,
        output_tokens=50,
        reasoning_tokens=0,
        total_output_tokens=50,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=250,
        response_id="hist",
        provider_assigned_message_id=None,
        message_id=None,
    )
    existing_promoted = UsageEventRow(
        event_key="response:r1",
        discovery_source="backup",
        session_id="s1",
        event_timestamp=TS_LATER,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=999,
        output_tokens=99,
        reasoning_tokens=0,
        total_output_tokens=99,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=1098,
        response_id="r1",
        provider_assigned_message_id="p1",
        message_id="m1",
    )
    repo.persist_ingestion_batch(
        events=[orphan_message, orphan_provider, unrelated_historical, existing_promoted],
        file_states=[],
        merge_on_conflict=True,
    )

    # Full-refresh authoritative batch overwrites response:r1 (preserving model_id via COALESCE)
    # and deletes superseded message:m1 and provider:p1 while leaving response:hist intact.
    authoritative_promoted = UsageEventRow(
        event_key="response:r1",
        discovery_source="cli",
        session_id="s1_new",
        event_timestamp=TS,
        model_code="gemini-4-neon-high",
        model_id=None,
        provider_id=24,
        input_tokens=150,
        output_tokens=30,
        reasoning_tokens=0,
        total_output_tokens=30,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=180,
        response_id="r1",
        provider_assigned_message_id="p1",
        message_id="m1",
    )
    repo.persist_ingestion_batch(events=[authoritative_promoted], file_states=[], merge_on_conflict=False)

    remaining = conn.execute(
        "SELECT event_key, discovery_source, session_id, model_id, total_tokens "
        "FROM antigravity_usage_events ORDER BY event_key"
    ).fetchall()
    assert remaining == [
        ("response:hist", "cli", "old_session", 1318, 250),
        ("response:r1", "cli", "s1_new", 1467, 180),
    ]

    # Verify provider: -> message: superseding and canonical_keys exclusion guard
    provider_promoted = UsageEventRow(
        event_key="provider:p2",
        discovery_source="cli",
        session_id="s2",
        event_timestamp=TS,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=10,
        output_tokens=5,
        reasoning_tokens=0,
        total_output_tokens=5,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=15,
        response_id=None,
        provider_assigned_message_id="p2",
        message_id="m2",
    )
    assert _collect_superseded_keys([provider_promoted]) == ["message:m2"]

    canonical_message_row = UsageEventRow(
        event_key="message:m2",
        discovery_source="cli",
        session_id="s2",
        event_timestamp=TS,
        model_code="gemini-4-neon-high",
        model_id=1467,
        provider_id=24,
        input_tokens=10,
        output_tokens=5,
        reasoning_tokens=0,
        total_output_tokens=5,
        cache_creation_tokens=0,
        cache_read_tokens=0,
        total_tokens=15,
        response_id=None,
        provider_assigned_message_id=None,
        message_id="m2",
    )
    assert _collect_superseded_keys([provider_promoted, canonical_message_row]) == []
    repo.close()
