"""SQLite schema and connection handling.

Table roles
-----------
source_files    one row per ingested file (the unit of idempotency and atomicity)   append-only
lead_rows       one row per non-blank CSV row: created / merged / rejected + reason  append-only
leads           current merged state of each lead, PII encrypted, phone blind-indexed  mutable state
events          the interaction ledger: every distinct, parseable event             append-only
event_rejects   malformed and duplicate event lines (no raw text: it may hold PII)  append-only
dispositions    the disposition catalogue, refreshed from dispositions.csv          reference data
meta            schema version + key fingerprint

Event -> lead linking is *not* stored: it is a pure function of (events, leads) and
is recomputed at report time. That is what lets an event that was an orphan after
drop_1 count once its lead arrives in drop_2 without ever mutating the ledger.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

from .catalog import Catalog

SCHEMA_VERSION = "1"

DDL = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dispositions (
    workflow_id TEXT NOT NULL,
    code        TEXT NOT NULL,
    label       TEXT NOT NULL,
    is_terminal INTEGER NOT NULL CHECK (is_terminal IN (0, 1)),
    is_success  INTEGER NOT NULL CHECK (is_success IN (0, 1)),
    PRIMARY KEY (workflow_id, code)
);

CREATE TABLE IF NOT EXISTS source_files (
    file_id        INTEGER PRIMARY KEY,               -- also the global ingestion order
    kind           TEXT NOT NULL CHECK (kind IN ('leads', 'events')),
    logical_name   TEXT NOT NULL,                     -- e.g. leads/motor_renewal/batch_001.csv
    workflow_id    TEXT,                              -- leads only
    batch_id       TEXT,                              -- leads only: file stem
    drop_label     TEXT NOT NULL,                     -- informational: directory it came from
    content_sha256 TEXT NOT NULL,
    schema_sha256  TEXT,                              -- leads only: schema version applied
    ingested_at    TEXT NOT NULL,
    UNIQUE (kind, logical_name),
    CHECK ((kind = 'leads') = (workflow_id IS NOT NULL AND batch_id IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS leads (
    lead_id         INTEGER PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    phone_hash      BLOB NOT NULL CHECK (length(phone_hash) = 16),  -- keyed blind index of canonical phone
    phone_last4     TEXT NOT NULL CHECK (length(phone_last4) = 4),
    external_ref    TEXT NOT NULL,                    -- value of the schema's reference field
    batch_id        TEXT NOT NULL,                    -- stem of the file that created the lead; never changes
    created_file_id INTEGER NOT NULL REFERENCES source_files(file_id),
    attributes      TEXT NOT NULL,                    -- JSON: non-PII fields, merged, pre-default
    pii             TEXT NOT NULL,                    -- JSON: {field: AES-GCM token}
    UNIQUE (workflow_id, phone_hash)
);
CREATE INDEX IF NOT EXISTS leads_ref ON leads (workflow_id, external_ref);

CREATE TABLE IF NOT EXISTS lead_rows (
    file_id        INTEGER NOT NULL REFERENCES source_files(file_id),
    row_number     INTEGER NOT NULL CHECK (row_number >= 1),
    outcome        TEXT NOT NULL CHECK (outcome IN ('created', 'merged', 'rejected')),
    reason         TEXT,
    lead_id        INTEGER REFERENCES leads(lead_id),
    field_warnings INTEGER NOT NULL DEFAULT 0 CHECK (field_warnings >= 0),
    PRIMARY KEY (file_id, row_number),
    CHECK ((outcome = 'rejected') = (reason IS NOT NULL)),
    CHECK ((outcome = 'rejected') = (lead_id IS NULL)),
    CHECK (outcome <> 'rejected' OR field_warnings = 0)
);

CREATE TABLE IF NOT EXISTS events (
    event_seq        INTEGER PRIMARY KEY,             -- arrival order
    event_id         TEXT NOT NULL UNIQUE,            -- dedupe key across all drops
    file_id          INTEGER NOT NULL REFERENCES source_files(file_id),
    line_no          INTEGER NOT NULL,
    event_type       TEXT,
    workflow_id      TEXT,
    call_id          TEXT,
    occurred_at_us   INTEGER,                         -- UTC epoch microseconds; NULL if unparseable
    occurred_at_raw  TEXT,                            -- kept only when it could not be parsed
    phone_status     TEXT NOT NULL CHECK (phone_status IN ('valid', 'invalid', 'missing')),
    phone_hash       BLOB,                            -- blind index; raw phone is never stored
    disposition_code TEXT,
    payload          TEXT,                            -- JSON
    CHECK ((phone_status = 'valid') = (phone_hash IS NOT NULL))
);
-- No secondary indexes on events: the report scans the ledger once and probes the
-- leads unique index / temp call_owner index, so extra indexes would only slow ingest.

CREATE TABLE IF NOT EXISTS event_rejects (
    file_id  INTEGER NOT NULL REFERENCES source_files(file_id),
    line_no  INTEGER NOT NULL,
    kind     TEXT NOT NULL CHECK (kind IN ('malformed', 'duplicate')),
    event_id TEXT,                                    -- duplicates only
    PRIMARY KEY (file_id, line_no)
);
"""

# The ledger and the audit logs are append-only: enforce it in the database, not just in code.
APPEND_ONLY_TABLES = ("events", "event_rejects", "lead_rows", "source_files")


def _append_only_triggers() -> str:
    out = []
    for t in APPEND_ONLY_TABLES:
        for op in ("UPDATE", "DELETE"):
            out.append(
                f"CREATE TRIGGER IF NOT EXISTS {t}_no_{op.lower()} BEFORE {op} ON {t} "
                f"BEGIN SELECT RAISE(ABORT, '{t} is append-only'); END;"
            )
    return "\n".join(out)


def close(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


class SchemaMismatch(RuntimeError):
    pass


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, isolation_level=None)  # explicit transactions only
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    # Event ids and phone hashes arrive in random order, so index inserts touch random
    # pages; the default 2 MB page cache made ingest degrade as the ledger grew.
    conn.execute("PRAGMA cache_size = -262144")   # 256 MB
    conn.execute("PRAGMA mmap_size = 1073741824")  # 1 GB
    conn.execute("PRAGMA temp_store = MEMORY")
    # Commits only append to the WAL; the WAL is folded into the main file once, when the
    # connection closes (see close()). Auto-checkpointing after every per-file commit
    # cost ~8 s per commit on Windows once the database passed ~100 MB.
    conn.execute("PRAGMA wal_autocheckpoint = 0")
    conn.executescript(DDL + _append_only_triggers())
    return conn


def check_meta(conn: sqlite3.Connection, key_fingerprint: str) -> None:
    """Pin schema version and key fingerprint on first use; refuse a mismatch later."""
    expected = {"schema_version": SCHEMA_VERSION, "key_fingerprint": key_fingerprint}
    conn.execute("BEGIN IMMEDIATE")
    try:
        for k, v in expected.items():
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (k,)).fetchone()
            if row is None:
                conn.execute("INSERT INTO meta (key, value) VALUES (?, ?)", (k, v))
            elif row[0] != v:
                raise SchemaMismatch(
                    f"database {k} is {row[0]!r} but this run uses {v!r}"
                    + (" - wrong LEDGER_SECRET / key file?" if k == "key_fingerprint" else ""))
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def sync_dispositions(conn: sqlite3.Connection, catalog: Catalog) -> None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("DELETE FROM dispositions")
        conn.executemany(
            "INSERT INTO dispositions VALUES (?, ?, ?, ?, ?)",
            [(d.workflow_id, d.code, d.label, int(d.is_terminal), int(d.is_success))
             for d in catalog.dispositions])
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
