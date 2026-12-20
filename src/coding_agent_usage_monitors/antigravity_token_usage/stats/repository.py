"""DuckDB repository for AntiGravity token usage statistics queries."""

from __future__ import annotations

from pathlib import Path
from collections.abc import Sequence

import duckdb

from coding_agent_usage_monitors.common.database import parse_db_timestamp

from .schemas import TokenUsageEvent


class StatsRepositoryError(RuntimeError):
    """Raised when stats queries cannot be executed."""


def normalize_discovery_sources(discovery_sources: Sequence[str] | None) -> tuple[str, ...] | None:
    """Validate and normalize an optional sequence of discovery_source labels.

    Args:
        discovery_sources: Sequence of discovery_source labels, or None.

    Returns:
        Tuple of discovery_source strings, or None when unfiltered.

    Raises:
        TypeError: If discovery_sources is a single string or bytes object.
    """
    if discovery_sources is None:
        return None
    if isinstance(discovery_sources, (str, bytes)):
        raise TypeError("discovery_sources must be a sequence of strings, not a single string.")
    return tuple(discovery_sources)


class StatsRepository:
    """Read-only repository for canonical AntiGravity usage events."""

    def __init__(self, database_path: Path) -> None:
        """Open the usage database in read-only mode.

        Args:
            database_path: Path to the DuckDB usage database.
        """
        self._connection = duckdb.connect(str(database_path), read_only=True)

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        self._connection.close()

    def fetch_token_events(self, discovery_sources: Sequence[str] | None = None) -> list[TokenUsageEvent]:
        """Load canonical token events from the AntiGravity usage table.

        Args:
            discovery_sources: Optional discovery_source labels to include. When None,
                all events are returned.

        Returns:
            Parsed canonical token usage events with a valid timestamp.

        Raises:
            TypeError: If discovery_sources is a single string or bytes object.
            StatsRepositoryError: If the canonical usage table cannot be queried.
        """
        normalized_sources = normalize_discovery_sources(discovery_sources)
        if normalized_sources is not None and len(normalized_sources) == 0:
            return []

        where_clause = ""
        params: list[str] = []
        if normalized_sources is not None:
            placeholders = ", ".join("?" for _ in normalized_sources)
            where_clause = f"WHERE discovery_source IN ({placeholders})\n"
            params = list(normalized_sources)

        # TODO: Push the since/until bounds into this query instead of loading the whole table.
        # StatsService currently filters by local reporting date after timezone conversion, so a
        # SQL-side filter needs to apply the same timezone offset to event_timestamp first.
        try:
            rows = self._connection.execute(
                f"""
SELECT
    COALESCE(model_code, 'unknown') AS model_code,
    CAST(event_timestamp AS VARCHAR) AS event_timestamp,
    input_tokens,
    output_tokens,
    reasoning_tokens,
    cache_creation_tokens,
    cache_read_tokens
FROM antigravity_usage_events
{where_clause}ORDER BY event_timestamp, model_code
                """,
                params,
            ).fetchall()
        except duckdb.Error as exc:
            raise StatsRepositoryError(
                "Failed to query antigravity_usage_events. Run `agy-token-usage ingest` first."
            ) from exc

        events: list[TokenUsageEvent] = []
        for row in rows:
            event_timestamp = parse_db_timestamp(row[1])
            if event_timestamp is None:
                continue
            events.append(
                TokenUsageEvent(
                    model_code=str(row[0]),
                    event_timestamp=event_timestamp,
                    input_tokens=int(row[2]),
                    output_tokens=int(row[3]),
                    reasoning_tokens=int(row[4]),
                    cache_creation_tokens=int(row[5]),
                    cache_read_tokens=int(row[6]),
                )
            )
        return events
