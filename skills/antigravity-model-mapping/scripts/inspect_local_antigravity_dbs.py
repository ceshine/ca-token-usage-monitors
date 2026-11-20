"""Inspect local AntiGravity SQLite conversation DBs and DuckDB for model ID-to-name triples.

Opens AntiGravity SQLite conversation databases strictly read-only (?mode=ro) and extracts
every observed (model_id, raw_slug, display_name) combination from gen_metadata and steps.
Optionally queries a local DuckDB database for unmapped placeholder model_code rows.
"""

from __future__ import annotations

import os
import ast
import sys
import json
import sqlite3
from pathlib import Path
from argparse import Namespace, ArgumentParser
from collections import Counter, defaultdict
from typing import Any

DEFAULT_PARSER_PATH = (
    Path(__file__).resolve().parents[3]
    / "src"
    / "coding_agent_usage_monitors"
    / "antigravity_token_usage"
    / "ingestion"
    / "parser.py"
)

DEFAULT_GEMINI_SUBDIRS: tuple[tuple[str, str], ...] = (
    ("antigravity", "default"),
    ("antigravity-cli", "cli"),
    ("antigravity-ide", "ide"),
    ("antigravity-acp", "acp"),
    ("antigravity-backup", "backup"),
)


def _read_varint(data: bytes, offset: int) -> tuple[int, int]:
    """Decode an unsigned protobuf LEB128 varint.

    Args:
        data (bytes): Raw protobuf payload.
        offset (int): Byte offset to start reading.

    Returns:
        tuple[int, int]: (value, next_offset).

    Raises:
        ValueError: On truncated or overflowed varint.
    """
    value = 0
    shift = 0
    for _ in range(10):
        if offset >= len(data):
            raise ValueError("Truncated protobuf varint")
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value, offset
        shift += 7
    raise ValueError("Overflowed protobuf varint")


def _parse_protobuf(data: bytes) -> list[tuple[int, int, int | bytes]]:
    """Decode top-level protobuf wire fields without external dependencies.

    Args:
        data (bytes): Raw protobuf message bytes.

    Returns:
        list[tuple[int, int, int | bytes]]: List of (field_number, wire_type, value).

    Raises:
        ValueError: On malformed wire types or truncated fields.
    """
    fields: list[tuple[int, int, int | bytes]] = []
    offset = 0
    end = len(data)
    while offset < end:
        tag, offset = _read_varint(data, offset)
        fnum, wtype = tag >> 3, tag & 7
        if wtype == 0:
            val, offset = _read_varint(data, offset)
            fields.append((fnum, wtype, val))
        elif wtype == 1:
            if offset + 8 > end:
                raise ValueError("Truncated fixed64")
            fields.append((fnum, wtype, data[offset : offset + 8]))
            offset += 8
        elif wtype == 2:
            length, offset = _read_varint(data, offset)
            if offset + length > end:
                raise ValueError("Truncated length-delimited field")
            fields.append((fnum, wtype, data[offset : offset + length]))
            offset += length
        elif wtype == 5:
            if offset + 4 > end:
                raise ValueError("Truncated fixed32")
            fields.append((fnum, wtype, data[offset : offset + 4]))
            offset += 4
        else:
            raise ValueError(f"Unsupported wire type {wtype}")
    return fields


def _get_varint(fields: list[tuple[int, int, int | bytes]], fnum: int) -> int | None:
    """Return the first varint field matching fnum, or None.

    Args:
        fields (list[tuple[int, int, int | bytes]]): Parsed protobuf fields.
        fnum (int): Target field number.

    Returns:
        int | None: Varint integer value or None.
    """
    for num, wtype, val in fields:
        if num == fnum and wtype == 0 and isinstance(val, int):
            return val
    return None


def _get_bytes(fields: list[tuple[int, int, int | bytes]], fnum: int) -> bytes | None:
    """Return the first bytes field matching fnum, or None.

    Args:
        fields (list[tuple[int, int, int | bytes]]): Parsed protobuf fields.
        fnum (int): Target field number.

    Returns:
        bytes | None: Raw field bytes or None.
    """
    for num, wtype, val in fields:
        if num == fnum and wtype == 2 and isinstance(val, bytes):
            return val
    return None


def _get_all_bytes(fields: list[tuple[int, int, int | bytes]], fnum: int) -> list[bytes]:
    """Return all repeated bytes fields matching fnum.

    Args:
        fields (list[tuple[int, int, int | bytes]]): Parsed protobuf fields.
        fnum (int): Target field number.

    Returns:
        list[bytes]: List of raw field byte payloads.
    """
    return [val for num, wtype, val in fields if num == fnum and wtype == 2 and isinstance(val, bytes)]


def _get_str(fields: list[tuple[int, int, int | bytes]], fnum: int) -> str | None:
    """Return the first UTF-8 string field matching fnum, or None.

    Args:
        fields (list[tuple[int, int, int | bytes]]): Parsed protobuf fields.
        fnum (int): Target field number.

    Returns:
        str | None: Decoded string or None.
    """
    raw = _get_bytes(fields, fnum)
    if raw is None:
        return None
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    return text or None


def load_known_numeric_map(parser_path: Path) -> dict[int, str]:
    """Load NUMERIC_MODEL_MAP from parser.py via AST without importing the package.

    Args:
        parser_path (Path): Path to parser.py.

    Returns:
        dict[int, str]: Known numeric model ID mapping, or empty dict if file not found.
    """
    if not parser_path.exists():
        return {}
    tree = ast.parse(parser_path.read_text(encoding="utf-8"))
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "NUMERIC_MODEL_MAP"
            and node.value is not None
        ):
            return ast.literal_eval(node.value)
    return {}


def discover_sqlite_databases(data_dir_override: str | None = None) -> list[tuple[str, Path]]:
    """Discover AntiGravity SQLite conversation databases matching package discovery rules.

    Args:
        data_dir_override (str | None, optional): Comma-separated root override. Defaults to None.

    Returns:
        list[tuple[str, Path]]: Deduplicated list of (discovery_source, resolved_db_path).
    """
    roots: list[tuple[str, Path]] = []
    env_override = data_dir_override if data_dir_override is not None else os.environ.get("ANTIGRAVITY_DATA_DIR")
    if env_override is not None:
        for raw_root in env_override.split(","):
            trimmed = raw_root.strip()
            if not trimmed:
                continue
            root_path = Path(trimmed).expanduser()
            conv_path = root_path / "conversations"
            if conv_path.is_dir():
                roots.append(("env", conv_path))
            elif root_path.is_dir():
                roots.append(("env", root_path))
    else:
        gemini_home_env = os.environ.get("GEMINI_HOME", "").strip()
        gemini_base = Path(gemini_home_env).expanduser() if gemini_home_env else Path.home() / ".gemini"
        for subdir, label in DEFAULT_GEMINI_SUBDIRS:
            conv_dir = gemini_base / subdir / "conversations"
            if conv_dir.is_dir():
                roots.append((label, conv_dir))
        config_dir = Path.home() / ".config" / "antigravity" / "conversations"
        if config_dir.is_dir():
            roots.append(("config", config_dir))

    seen: set[Path] = set()
    discovered: list[tuple[str, Path]] = []
    for source, root in roots:
        for db_path in sorted(root.rglob("*.db")):
            if not db_path.is_file():
                continue
            resolved = db_path.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            discovered.append((source, resolved))
    return discovered


def _extract_usage_model_ids(usage_blobs: list[bytes]) -> list[int]:
    """Extract non-zero ModelUsage field 1 numeric IDs from usage blobs.

    Args:
        usage_blobs (list[bytes]): List of ModelUsage protobuf byte payloads.

    Returns:
        list[int]: Non-zero numeric model IDs.
    """
    ids: list[int] = []
    for blob in usage_blobs:
        try:
            fields = _parse_protobuf(blob)
        except ValueError:
            continue
        mid = _get_varint(fields, 1)
        if mid and mid != 0:
            ids.append(mid)
    return ids


def scan_sqlite_db(db_path: Path) -> list[tuple[int | None, str | None, str | None, str]]:
    """Extract (model_id, primary_slug, display_name, table) records from one SQLite DB.

    Args:
        db_path (Path): Path to an AntiGravity SQLite conversation database.

    Returns:
        list[tuple[int | None, str | None, str | None, str]]: Extracted observations.
    """
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    observations: list[tuple[int | None, str | None, str | None, str]] = []
    conn = sqlite3.connect(uri, uri=True, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout = 5000")
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()}

        if "gen_metadata" in tables:
            for (blob,) in conn.execute("SELECT data FROM gen_metadata WHERE data IS NOT NULL").fetchall():
                if not isinstance(blob, (bytes, bytearray)):
                    continue
                try:
                    gen_fields = _parse_protobuf(bytes(blob))
                    chat_bytes = _get_bytes(gen_fields, 1)
                    if not chat_bytes:
                        continue
                    chat_fields = _parse_protobuf(chat_bytes)
                except ValueError:
                    continue
                meta_id = _get_varint(chat_fields, 3)
                slug = _get_str(chat_fields, 19)
                display = _get_str(chat_fields, 21)

                usage_blobs: list[bytes] = []
                primary = _get_bytes(chat_fields, 4)
                if primary:
                    usage_blobs.append(primary)
                for retry_blob in _get_all_bytes(chat_fields, 17):
                    try:
                        retry_fields = _parse_protobuf(retry_blob)
                    except ValueError:
                        continue
                    nested = _get_bytes(retry_fields, 2)
                    if nested:
                        usage_blobs.append(nested)

                ids = _extract_usage_model_ids(usage_blobs)
                if meta_id and meta_id not in ids:
                    ids.append(meta_id)
                if ids:
                    for mid in ids:
                        observations.append((mid, slug, display, "gen_metadata"))
                elif slug or display:
                    observations.append((None, slug, display, "gen_metadata"))

        if "steps" in tables:
            for (blob,) in conn.execute("SELECT metadata FROM steps WHERE metadata IS NOT NULL").fetchall():
                if not isinstance(blob, (bytes, bytearray)):
                    continue
                try:
                    step_fields = _parse_protobuf(bytes(blob))
                except ValueError:
                    continue
                meta_id: int | None = None
                slug: str | None = None
                display: str | None = None
                info_bytes = _get_bytes(step_fields, 24)
                if info_bytes:
                    try:
                        info_fields = _parse_protobuf(info_bytes)
                        meta_id = _get_varint(info_fields, 1)
                        display = _get_str(info_fields, 8)
                        slug = _get_str(info_fields, 12)
                    except ValueError:
                        pass

                usage_blobs = []
                primary = _get_bytes(step_fields, 9)
                if primary:
                    usage_blobs.append(primary)
                for retry_blob in _get_all_bytes(step_fields, 28):
                    try:
                        retry_fields = _parse_protobuf(retry_blob)
                    except ValueError:
                        continue
                    nested = _get_bytes(retry_fields, 2)
                    if nested:
                        usage_blobs.append(nested)

                ids = _extract_usage_model_ids(usage_blobs)
                if meta_id and meta_id not in ids:
                    ids.append(meta_id)
                if ids:
                    for mid in ids:
                        observations.append((mid, slug, display, "steps"))
                elif slug or display:
                    observations.append((None, slug, display, "steps"))
    finally:
        conn.close()
    return observations


def query_duckdb_models(duckdb_path: Path, known_map: dict[int, str], only_unmapped: bool) -> list[dict[str, Any]]:
    """Query antigravity_usage_events in DuckDB for observed (model_id, model_code) pairs.

    Args:
        duckdb_path (Path): Path to the DuckDB database file.
        known_map (dict[int, str]): Known NUMERIC_MODEL_MAP entries.
        only_unmapped (bool): If True, return only placeholder or unlisted model_id rows.

    Returns:
        list[dict[str, Any]]: Aggregated rows with model_id, model_code, and event_count.
    """
    import duckdb  # Optional dependency only needed when --duckdb is passed

    conn = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
        if "antigravity_usage_events" not in tables:
            return []
        cols = {row[0] for row in conn.execute("DESCRIBE antigravity_usage_events").fetchall()}
        if "model_id" in cols:
            rows = conn.execute(
                """
                SELECT model_id, model_code, COUNT(*) AS cnt
                FROM antigravity_usage_events
                GROUP BY 1, 2
                ORDER BY 1 NULLS LAST, 2
                """
            ).fetchall()
        else:
            rows = [
                (None, code, cnt)
                for code, cnt in conn.execute(
                    "SELECT model_code, COUNT(*) FROM antigravity_usage_events GROUP BY 1 ORDER BY 1"
                ).fetchall()
            ]
    finally:
        conn.close()

    results: list[dict[str, Any]] = []
    for mid, code, cnt in rows:
        is_placeholder = isinstance(code, str) and code.startswith(("model_placeholder_m", "antigravity-model-"))
        is_unmapped_id = mid is not None and mid not in known_map
        if only_unmapped and not (is_placeholder or is_unmapped_id):
            continue
        results.append({"model_id": mid, "model_code": code, "event_count": int(cnt)})
    return results


def parse_args(argv: list[str] | None = None) -> Namespace:
    """Parse CLI arguments.

    Args:
        argv (list[str] | None, optional): Argument list override. Defaults to None.

    Returns:
        Namespace: Parsed arguments.
    """
    parser = ArgumentParser(
        description="Inspect local AntiGravity SQLite conversation DBs and DuckDB for model ID-to-name mappings."
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="Comma-separated AntiGravity data root override (replaces default ~/.gemini/antigravity* roots).",
    )
    parser.add_argument(
        "--duckdb",
        type=Path,
        default=None,
        help="Optional path to token_usage.duckdb to inspect persisted antigravity_usage_events.",
    )
    parser.add_argument(
        "--parser-path",
        type=Path,
        default=DEFAULT_PARSER_PATH,
        help="Path to parser.py for classifying known vs. unmapped model IDs.",
    )
    parser.add_argument(
        "--id",
        dest="filter_ids",
        type=int,
        action="append",
        default=[],
        help="Filter output to specific numeric model ID(s) (repeatable).",
    )
    parser.add_argument(
        "--only-unmapped",
        action="store_true",
        help="Show only model IDs missing from parser.py's NUMERIC_MODEL_MAP (or placeholder codes in DuckDB).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output results as JSON.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for inspecting local AntiGravity SQLite and DuckDB files.

    Args:
        argv (list[str] | None, optional): Argument list override. Defaults to None.

    Returns:
        int: Process exit code.
    """
    args = parse_args(argv)
    known_map = load_known_numeric_map(args.parser_path)
    filter_set = set(args.filter_ids)

    discovered = discover_sqlite_databases(args.data_dir)
    triple_counts: Counter[tuple[int | None, str | None, str | None]] = Counter()
    triple_sessions: dict[tuple[int | None, str | None, str | None], set[str]] = defaultdict(set)
    failed_dbs: list[str] = []

    for _source, db_path in discovered:
        try:
            obs = scan_sqlite_db(db_path)
        except sqlite3.Error as err:
            failed_dbs.append(f"{db_path}: {err}")
            continue
        session_id = db_path.stem
        for mid, slug, display, _table in obs:
            if filter_set and mid not in filter_set:
                continue
            if args.only_unmapped and (mid is None or mid in known_map):
                continue
            key = (mid, slug, display)
            triple_counts[key] += 1
            if len(triple_sessions[key]) < 3:
                triple_sessions[key].add(session_id)

    sqlite_records = [
        {
            "model_id": mid,
            "known_code": known_map.get(mid) if mid is not None else None,
            "raw_slug": slug,
            "display_name": display,
            "observations": count,
            "sample_sessions": sorted(triple_sessions[(mid, slug, display)]),
        }
        for (mid, slug, display), count in sorted(
            triple_counts.items(),
            key=lambda item: (item[0][0] if item[0][0] is not None else -1, item[0][1] or "", item[0][2] or ""),
        )
    ]

    duckdb_records: list[dict[str, Any]] = []
    if args.duckdb is not None:
        duckdb_path = args.duckdb.expanduser().resolve()
        if duckdb_path.exists():
            duckdb_records = query_duckdb_models(duckdb_path, known_map, args.only_unmapped)
            if filter_set:
                duckdb_records = [r for r in duckdb_records if r["model_id"] in filter_set]
        else:
            print(f"Warning: DuckDB path does not exist: {duckdb_path}", file=sys.stderr)

    if args.json:
        print(
            json.dumps(
                {
                    "sqlite_databases_discovered": len(discovered),
                    "sqlite_databases_failed": failed_dbs,
                    "sqlite_observations": sqlite_records,
                    "duckdb_models": duckdb_records,
                },
                indent=2,
            )
        )
        return 0

    print(f"SQLite conversation DBs discovered: {len(discovered)} (failed: {len(failed_dbs)})")
    if failed_dbs:
        for failure in failed_dbs:
            print(f"Warning: failed to inspect SQLite DB: {failure}", file=sys.stderr)
    if sqlite_records:
        print("\n=== SQLite Observed (model_id, raw_slug, display_name) ===")
        for rec in sqlite_records:
            mid_str = f"{rec['model_id']:4d}" if rec["model_id"] is not None else "None"
            known_str = rec["known_code"] or "<UNMAPPED>"
            print(
                f"  id={mid_str} parser={known_str:30s} slug={rec['raw_slug']!r:32s} "
                f"display={rec['display_name']!r:28s} count={rec['observations']}"
            )
    else:
        print("  (No matching SQLite observations found. If running sandboxed, pass --data-dir or check host access.)")

    if args.duckdb is not None:
        print(f"\n=== DuckDB ({args.duckdb}) ===")
        if duckdb_records:
            for rec in duckdb_records:
                mid_str = f"{rec['model_id']:4d}" if rec["model_id"] is not None else "None"
                print(f"  id={mid_str} model_code={rec['model_code']:34s} events={rec['event_count']}")
        else:
            print("  (No matching rows in antigravity_usage_events.)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
