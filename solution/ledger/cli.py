"""Command-line interface.

    python solution/main.py ingest data/drop_1 [data/drop_2 ...]   # a drop, several drops, or a dir of drops
    python solution/main.py report --out reports/
    python solution/main.py status                                  # data-quality snapshot on stdout

State lives in --state-dir (default ./.ledger, or $LEDGER_STATE_DIR): ledger.db plus,
unless $LEDGER_SECRET is set, the master key file secret.key.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from . import db
from .catalog import Catalog, CatalogError
from .crypto import PiiVault
from .ingest import IngestError, ingest_paths
from .report import data_quality, derive, write_reports

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SCHEMAS = REPO_ROOT / "assignment-a-data" / "schemas"


def _common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--state-dir", type=Path, default=Path(os.environ.get("LEDGER_STATE_DIR", ".ledger")),
                   help="directory for ledger.db and secret.key (default: .ledger)")
    p.add_argument("--db", type=Path, help="database path (default: <state-dir>/ledger.db)")
    p.add_argument("--schemas", type=Path, default=DEFAULT_SCHEMAS,
                   help="directory with <workflow>.json lead schemas and dispositions.csv")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="ledger", description="Interaction ledger & reporting pipeline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest", help="ingest one or more drops (idempotent)")
    p.add_argument("paths", nargs="+", type=Path)
    p.add_argument("--workers", type=int, default=min(4, os.cpu_count() or 1),
                   help="processes for parsing event files (1 = serial; output is identical)")
    _common(p)
    p = sub.add_parser("report", help="write the five report files")
    p.add_argument("--out", type=Path, required=True)
    _common(p)
    p = sub.add_parser("status", help="print data_quality.json for the current state")
    _common(p)
    return ap


def _open(args):
    state = args.state_dir
    state.mkdir(parents=True, exist_ok=True)
    ignore = state / ".gitignore"
    if not ignore.exists():
        ignore.write_text("# local pipeline state: database and key material, never commit\n*\n")
    catalog = Catalog.load(args.schemas)
    vault = PiiVault.load(state / "secret.key")
    conn = db.connect(args.db or state / "ledger.db")
    db.check_meta(conn, vault.fingerprint)
    db.sync_dispositions(conn, catalog)
    return conn, vault, catalog


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    t0 = time.perf_counter()
    try:
        conn, vault, catalog = _open(args)
        try:
            if args.cmd == "ingest":
                ingest_paths(conn, vault, catalog, args.paths, workers=args.workers)
            elif args.cmd == "report":
                counts = write_reports(conn, args.out)
                print(f"wrote reports to {args.out}: " + ", ".join(f"{k}={v}" for k, v in counts.items()))
            elif args.cmd == "status":
                conn.execute("BEGIN")
                try:
                    derive(conn)
                    print(json.dumps(data_quality(conn), indent=2))
                finally:
                    conn.execute("COMMIT")
        finally:
            db.close(conn)
    except (IngestError, CatalogError, db.SchemaMismatch) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"done in {time.perf_counter() - t0:.2f}s wall, {time.process_time():.2f}s cpu (main process)",
          file=sys.stderr)
    return 0
