"""High-level ingestion service for AntiGravity token usage."""

from __future__ import annotations

import logging
from pathlib import Path
from datetime import UTC, datetime

from .dedupe import deduplicate_events
from .errors import AntiGravityIngestionError
from .parser import parse_database
from .schemas import RawUsageEvent, IngestionCounters, IngestionFileState
from .discovery import discover_databases
from .repository import IngestionRepository

LOGGER = logging.getLogger(__name__)


def _build_file_state(canonical_path: Path, discovery_source: str) -> IngestionFileState:
    """Snapshot filesystem metadata for a resolved SQLite database and its optional WAL sidecar.

    Args:
        canonical_path (Path): Resolved canonical path to the SQLite `.db` file.
        discovery_source (str): Assigned discovery source label.

    Returns:
        IngestionFileState: Current size/mtime state for the resolved `.db` and optional `-wal`.

    Raises:
        OSError: If statting the `.db` file fails, or if statting `-wal` fails with a non-missing error.
    """
    db_stat = canonical_path.stat()

    wal_path = Path(f"{canonical_path}-wal")
    wal_size_bytes: int | None = None
    wal_mtime: datetime | None = None
    try:
        wal_stat = wal_path.stat()
        wal_size_bytes = wal_stat.st_size
        wal_mtime = datetime.fromtimestamp(wal_stat.st_mtime, tz=UTC)
    except FileNotFoundError:
        pass

    return IngestionFileState(
        database_path=str(canonical_path),
        discovery_source=discovery_source,
        file_size_bytes=db_stat.st_size,
        file_mtime=datetime.fromtimestamp(db_stat.st_mtime, tz=UTC),
        wal_size_bytes=wal_size_bytes,
        wal_mtime=wal_mtime,
    )


def _file_state_matches(existing: IngestionFileState | None, current: IngestionFileState) -> bool:
    """Return True when stored file state exactly matches the current filesystem snapshot.

    Args:
        existing (IngestionFileState | None): Previously recorded file state, or None.
        current (IngestionFileState): Current pre-parse file state snapshot.

    Returns:
        bool: True if source label, `.db` metadata, and `-wal` metadata are all unchanged.
    """
    if existing is None:
        return False
    return (
        existing.discovery_source == current.discovery_source
        and existing.file_size_bytes == current.file_size_bytes
        and existing.file_mtime == current.file_mtime
        and existing.wal_size_bytes == current.wal_size_bytes
        and existing.wal_mtime == current.wal_mtime
    )


class IngestionService:
    """Orchestrates discovery, incremental change detection, parsing, deduplication, and persistence."""

    def __init__(self, repository: IngestionRepository) -> None:
        """Initialize IngestionService.

        Args:
            repository (IngestionRepository): DuckDB persistence repository.
        """
        self._repository: IngestionRepository = repository

    def ingest(
        self,
        override_env: dict[str, str] | None = None,
        full_refresh: bool = False,
    ) -> IngestionCounters:
        """Run AntiGravity token usage ingestion workflow.

        Args:
            override_env (dict[str, str] | None, optional): Optional environment overrides for discovery.
                Defaults to None.
            full_refresh (bool, optional): When True, bypass file-state skipping, re-parse every discovered
                database, clean up superseded lower-precedence keys, and authoritatively upsert canonical rows.
                Defaults to False.

        Returns:
            IngestionCounters: Statistics and status counters for the ingestion run.
        """
        self._repository.ensure_schema()
        counters = IngestionCounters()
        discovered_dbs = discover_databases(override_env=override_env)
        counters.databases_discovered = len(discovered_dbs)

        prior_file_states = {} if full_refresh else self._repository.get_all_file_states()
        all_candidate_events: list[RawUsageEvent] = []
        parsed_file_states: list[IngestionFileState] = []

        for db in discovered_dbs:
            canonical_path_str = str(db.database_path)
            try:
                canonical_path = db.database_path.resolve()
                canonical_path_str = str(canonical_path)
                current_file_state = _build_file_state(canonical_path, db.discovery_source)
            except OSError as err:
                LOGGER.warning("Failed to stat AntiGravity database %s: %s", canonical_path_str, err)
                counters.databases_failed += 1
                counters.failed_databases.append(canonical_path_str)
                continue

            if not full_refresh and _file_state_matches(
                prior_file_states.get(current_file_state.database_path),
                current_file_state,
            ):
                counters.databases_skipped_unchanged += 1
                continue

            try:
                parse_result = parse_database(db)
                counters.databases_parsed += 1
                counters.raw_events_extracted += len(parse_result.events)
                counters.missing_optional_tables += parse_result.missing_optional_tables
                all_candidate_events.extend(parse_result.events)
                parsed_file_states.append(current_file_state)
            except AntiGravityIngestionError as err:
                LOGGER.warning("Failed to parse AntiGravity database %s: %s", canonical_path_str, err)
                counters.databases_failed += 1
                counters.failed_databases.append(canonical_path_str)
            except Exception as err:  # noqa: BLE001
                LOGGER.error(
                    "Unexpected failure while parsing AntiGravity database %s: %s",
                    canonical_path_str,
                    err,
                )
                counters.databases_failed += 1
                counters.failed_databases.append(canonical_path_str)

        if counters.databases_failed > 0:
            LOGGER.error(
                "Ingestion aborted due to %d failed database(s); canonical DuckDB tables left unchanged.",
                counters.databases_failed,
            )
            return counters

        if not parsed_file_states:
            return counters

        canonical_events = deduplicate_events(all_candidate_events)
        counters.canonical_events_written = len(canonical_events)
        counters.duplicate_events_merged = counters.raw_events_extracted - counters.canonical_events_written

        self._repository.persist_ingestion_batch(
            events=canonical_events,
            file_states=parsed_file_states,
            merge_on_conflict=not full_refresh,
        )
        return counters
