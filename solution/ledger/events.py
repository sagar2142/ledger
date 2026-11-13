"""Event JSONL ingestion into the append-only ledger.

Per line: malformed -> duplicate -> stored. Orphan and unknown-disposition status are
*not* decided here, because both depend on leads that may arrive in a later drop;
they are derived at report time (see report.py).
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from functools import lru_cache
from typing import Callable

from .crypto import BlindIndex
from .normalize import normalize_phone, parse_timestamp_us

_SQL_CHUNK = 900  # stay below SQLite's bound-parameter limit


@dataclass
class EventFileStats:
    lines: int = 0
    malformed: int = 0
    duplicates: int = 0
    stored: int = 0


_cached_phone = lru_cache(maxsize=1 << 18)(normalize_phone)  # a call's events repeat its phone


def _as_id(v) -> str | None:
    """event_id / call_id: non-empty string, or an integer (coerced). Anything else is invalid."""
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return str(v)
    if isinstance(v, str) and v.strip():
        return v.strip()
    return None


def _opt_str(v) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def parse_line(raw: bytes) -> dict | None:
    """Decode one line. Returns the JSON object, or None if malformed (bad UTF-8, bad JSON,
    not an object, or no usable event_id)."""
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(obj, dict) or _as_id(obj.get("event_id")) is None:
        return None
    return obj


def to_ledger_row(obj: dict, phone_index: Callable[[str], bytes]) -> tuple:
    """Normalise a parsed event into ledger columns (in ROW_COLUMNS order, minus file_id and
    line_no). The raw phone is reduced to a blind index and never leaves this function."""
    event_type = _opt_str(obj.get("event_type"))
    raw_phone = obj.get("phone")
    if raw_phone is None or (isinstance(raw_phone, str) and not raw_phone.strip()):
        phone_status, phone_hash = "missing", None
    else:
        canonical = _cached_phone(str(raw_phone))
        phone_status, phone_hash = ("valid", phone_index(canonical)) if canonical else ("invalid", None)

    raw_ts = obj.get("occurred_at")
    ts_us = parse_timestamp_us(raw_ts)
    payload = obj.get("payload")
    code = None
    if event_type and event_type.startswith("disposition.") and isinstance(payload, dict):
        code = _opt_str(payload.get("disposition_code"))
    return (
        _as_id(obj["event_id"]),
        event_type,
        _opt_str(obj.get("workflow_id")),
        _as_id(obj.get("call_id")),
        ts_us,
        # raw text kept only for audit of values we could not parse (it is not PII)
        raw_ts if ts_us is None and isinstance(raw_ts, str) else None,
        phone_status,
        phone_hash,
        code,
        json.dumps(payload, sort_keys=True, ensure_ascii=False) if payload is not None else None,
    )


@dataclass
class ParsedEventFile:
    lines: int                          # non-empty lines read
    malformed: list[int]                # line numbers
    rows: list[tuple[int, tuple]]       # (line_no, to_ledger_row(...)) in file order


def parse_event_file(data: bytes, phone_index: Callable[[str], bytes]) -> ParsedEventFile:
    """Pure: bytes in, normalised rows out. No database access, so it can run in a worker."""
    parsed = ParsedEventFile(0, [], [])
    for line_no, raw in enumerate(data.split(b"\n"), start=1):
        if not raw.strip():
            continue  # empty lines are not "lines read"
        parsed.lines += 1
        obj = parse_line(raw)
        if obj is None:
            parsed.malformed.append(line_no)
        else:
            parsed.rows.append((line_no, to_ledger_row(obj, phone_index)))
    return parsed


_worker_indexes: dict[bytes, BlindIndex] = {}


def parse_event_file_in_worker(data: bytes, index_key: bytes) -> ParsedEventFile:
    """Entry point for ProcessPoolExecutor; keeps one memoising index per worker process."""
    index = _worker_indexes.get(index_key)
    if index is None:
        index = _worker_indexes[index_key] = BlindIndex(index_key)
    return parse_event_file(data, index)


def store_event_file(conn: sqlite3.Connection, parsed: ParsedEventFile, file_id: int) -> EventFileStats:
    """Dedupe against the ledger and append, inside the caller's transaction. Runs strictly
    in file order, so "first occurrence wins" is deterministic."""
    stats = EventFileStats(lines=parsed.lines, malformed=len(parsed.malformed))
    rejects = [(file_id, n, "malformed", None) for n in parsed.malformed]

    # Which event_ids does the ledger already hold? (chunked IN-lookup on the unique index)
    ids = list({row[0] for _, row in parsed.rows})
    known: set[str] = set()
    for i in range(0, len(ids), _SQL_CHUNK):
        chunk = ids[i:i + _SQL_CHUNK]
        known.update(r[0] for r in conn.execute(
            f"SELECT event_id FROM events WHERE event_id IN ({','.join('?' * len(chunk))})", chunk))

    rows = []
    for line_no, row in parsed.rows:
        eid = row[0]
        if eid in known:  # seen in an earlier file/drop, or earlier in this file
            stats.duplicates += 1
            rejects.append((file_id, line_no, "duplicate", eid))
            continue
        known.add(eid)
        rows.append((eid, file_id, line_no, *row[1:]))
    stats.stored = len(rows)

    conn.executemany(
        "INSERT INTO events (event_id, file_id, line_no, event_type, workflow_id, call_id, occurred_at_us,"
        " occurred_at_raw, phone_status, phone_hash, disposition_code, payload)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    conn.executemany("INSERT INTO event_rejects (file_id, line_no, kind, event_id) VALUES (?, ?, ?, ?)", rejects)
    return stats
