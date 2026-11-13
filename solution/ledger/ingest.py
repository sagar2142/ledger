"""Drop discovery and per-file, transactional, idempotent ingestion.

Idempotency unit = file. A file is identified by its logical name inside the drop
(``leads/<workflow>/<file>.csv`` or ``events/<file>.jsonl``) and fingerprinted by
SHA-256 of its bytes:

* same name, same bytes   -> already ingested, skipped (re-runs change nothing)
* same name, other bytes  -> conflict, refused loudly (a silent re-ingest would
                             double-count merges; an overwrite would rewrite history)
* new name                -> processed

Each file is processed in one IMMEDIATE transaction together with its
source_files row, so a crash leaves either the whole file or none of it, and the
next run resumes at the first unprocessed file.
"""
from __future__ import annotations

import hashlib
from collections import deque
from concurrent.futures import ProcessPoolExecutor
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .catalog import Catalog
from .crypto import PiiVault
from .events import ParsedEventFile, parse_event_file, parse_event_file_in_worker, store_event_file
from .leads import ingest_lead_file


class IngestError(RuntimeError):
    pass


@dataclass(frozen=True)
class SourceFile:
    kind: str            # 'leads' | 'events'
    logical_name: str
    path: Path
    drop_label: str
    workflow_id: str | None = None

    @property
    def batch_id(self) -> str | None:
        return self.path.stem if self.kind == "leads" else None


def _is_drop(d: Path) -> bool:
    return (d / "leads").is_dir() or (d / "events").is_dir()


def discover_drops(path: Path) -> list[Path]:
    """A drop directory, or a directory of drops (processed in name order)."""
    path = Path(path)
    if not path.is_dir():
        raise IngestError(f"not a directory: {path}")
    if _is_drop(path):
        return [path]
    drops = sorted((d for d in path.iterdir() if d.is_dir() and _is_drop(d)), key=lambda d: d.name)
    if not drops:
        raise IngestError(f"{path} contains neither leads/ nor events/ nor drop sub-directories")
    return drops


def files_in_drop(drop: Path) -> list[SourceFile]:
    """Lead files first (workflow, then filename order), then event files in filename order."""
    out: list[SourceFile] = []
    leads_dir = drop / "leads"
    if leads_dir.is_dir():
        for wf_dir in sorted((d for d in leads_dir.iterdir() if d.is_dir()), key=lambda d: d.name):
            for f in sorted(wf_dir.glob("*.csv"), key=lambda p: p.name):
                out.append(SourceFile("leads", f"leads/{wf_dir.name}/{f.name}", f, drop.name, wf_dir.name))
    events_dir = drop / "events"
    if events_dir.is_dir():
        for f in sorted(events_dir.glob("*.jsonl"), key=lambda p: p.name):
            out.append(SourceFile("events", f"events/{f.name}", f, drop.name))
    return out


def _registry_check(conn: sqlite3.Connection, sf: SourceFile, sha: str) -> bool:
    """True if this exact file was already ingested; raises if the name was used for other bytes."""
    prev = conn.execute("SELECT content_sha256 FROM source_files WHERE kind = ? AND logical_name = ?",
                        (sf.kind, sf.logical_name)).fetchone()
    if prev is None:
        return False
    if prev[0] == sha:
        return True
    raise IngestError(f"{sf.logical_name}: already ingested with different content "
                      f"(sha256 {prev[0][:12]} vs {sha[:12]}); refusing to rewrite history")


def ingest_file(conn: sqlite3.Connection, vault: PiiVault, catalog: Catalog, sf: SourceFile,
                data: bytes | None = None, parsed: ParsedEventFile | None = None) -> str:
    """Ingest one file atomically. `parsed` lets the caller pre-parse event files elsewhere."""
    if data is None:
        data = sf.path.read_bytes()
    sha = hashlib.sha256(data).hexdigest()
    schema = None
    if sf.kind == "leads":
        schema = catalog.schemas.get(sf.workflow_id)
        if schema is None:
            raise IngestError(f"{sf.logical_name}: no lead schema for workflow {sf.workflow_id!r}")
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError as e:
            raise IngestError(f"{sf.logical_name}: not valid UTF-8 ({e})") from None

    conn.execute("BEGIN IMMEDIATE")
    try:
        if _registry_check(conn, sf, sha):
            conn.execute("ROLLBACK")
            return "skipped (already ingested)"
        file_id = conn.execute(
            "INSERT INTO source_files (kind, logical_name, workflow_id, batch_id, drop_label, content_sha256,"
            " schema_sha256, ingested_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (sf.kind, sf.logical_name, sf.workflow_id, sf.batch_id, sf.drop_label, sha,
             schema.sha256 if schema else None, datetime.now(timezone.utc).isoformat(timespec="seconds")),
        ).lastrowid

        if sf.kind == "leads":
            s = ingest_lead_file(conn, vault, schema, text, file_id, sf.batch_id)
            msg = (f"{s.rows} rows: {s.created} new leads, {s.merged} merged, "
                   f"{s.rejected} rejected, {s.warnings} field warnings")
        else:
            if parsed is None:
                parsed = parse_event_file(data, vault.phone_index)
            s = store_event_file(conn, parsed, file_id)
            msg = f"{s.lines} lines: {s.stored} stored, {s.duplicates} duplicate, {s.malformed} malformed"
        conn.execute("COMMIT")
        return msg
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def ingest_paths(conn: sqlite3.Connection, vault: PiiVault, catalog: Catalog, paths: list[Path],
                 workers: int = 1, log=print) -> None:
    """Ingest drops in order. With workers > 1, event files are parsed and normalised in a
    process pool (pure CPU work), while dedupe and writes stay in this process and in file
    order, so the result is identical to a serial run."""
    drops = [d for p in paths for d in discover_drops(p)]
    n_event_files = sum(sf.kind == "events" for d in drops for sf in files_in_drop(d))
    pool = ProcessPoolExecutor(workers) if workers > 1 and n_event_files > 1 else None
    try:
        for drop in drops:
            files = files_in_drop(drop)
            if not files:
                log(f"[{drop.name}] no lead or event files found")
            pending: deque = deque()  # (sf, data, future) in file order

            def commit_oldest():
                sf, data, fut = pending.popleft()
                t0 = time.perf_counter()
                msg = ingest_file(conn, vault, catalog, sf, data, fut.result())
                log(f"[{drop.name}] {sf.logical_name}: {msg} ({time.perf_counter() - t0:.2f}s)")

            for sf in files:
                if pool is not None and sf.kind == "events":
                    data = sf.path.read_bytes()
                    if _registry_check(conn, sf, hashlib.sha256(data).hexdigest()):
                        log(f"[{drop.name}] {sf.logical_name}: skipped (already ingested)")
                        continue
                    pending.append((sf, data, pool.submit(parse_event_file_in_worker, data,
                                                          vault.phone_index.key)))
                    while len(pending) > 2 * workers:  # bounded read-ahead
                        commit_oldest()
                else:
                    while pending:
                        commit_oldest()
                    t0 = time.perf_counter()
                    msg = ingest_file(conn, vault, catalog, sf)
                    log(f"[{drop.name}] {sf.logical_name}: {msg} ({time.perf_counter() - t0:.2f}s)")
            while pending:
                commit_oldest()
    finally:
        if pool is not None:
            pool.shutdown(cancel_futures=True)
