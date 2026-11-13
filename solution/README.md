# Interaction ledger & reporting pipeline (Assignment A)

Python 3.10+ (developed on 3.10, no version-specific APIs), SQLite, one third-party
dependency (`cryptography`). Design notes and decisions are in [`../SUBMISSION.md`](../SUBMISSION.md).

## Run

From the repo root:

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python assignment-a-data/tools/generate_data.py --seed 42 --scale small --out data

python solution/main.py ingest data/drop_1
python solution/main.py ingest data/drop_2
python solution/main.py report --out reports/

python -m pytest solution          # 135 tests, ~1 min (runs the generator twice)
```

Other forms:

```bash
python solution/main.py ingest data/drop_1 data/drop_2   # several drops, in argument order
python solution/main.py ingest data                      # a directory of drops, in name order
python solution/main.py status                           # data_quality.json for the current state
python solution/main.py ingest data --workers 1          # serial event parsing (default: up to 4 processes)
```

Every command takes `--state-dir` (default `./.ledger`, or `$LEDGER_STATE_DIR`), `--db` and
`--schemas` (default `assignment-a-data/schemas`).

## State and secrets

`.ledger/` holds `ledger.db` and, unless `LEDGER_SECRET` is set, `secret.key`: a random
32-byte master key generated on first run. The directory writes its own `.gitignore`, so
neither file can be committed. Set `LEDGER_SECRET` (base64 of at least 32 bytes) to supply
the key from a secret manager. If you lose the key, you lose the ability to match new
events to existing leads. The database stores a key fingerprint and refuses to run with a
different key.

Start from scratch with `rm -rf .ledger`.

## Layout

```
solution/
  main.py              entry point
  ledger/
    cli.py             argument parsing, wiring
    catalog.py         workflow schemas + disposition catalogue
    normalize.py       pure normalisers: headers, phone, date, decimal, enum, timestamps
    crypto.py          blind index (HMAC) + AES-GCM field encryption
    db.py              schema (DDL, append-only triggers), connection settings
    leads.py           CSV validation, rejection, merge
    events.py          JSONL parsing, dedupe, append to ledger
    ingest.py          drop discovery, per-file transactions, idempotency registry
    report.py          SQL derivation of calls / buckets / reports, file writers
  tests/
    test_normalize.py  phone, date, decimal, enum, timestamp rules
    test_leads.py      rejection order, warnings, blank rows, header aliases, merge, defaults
    test_events_report.py  linking, orphans, overrides, effective disposition, buckets, IST dates
    test_pipeline.py   generated data vs oracle, idempotency, incremental == all-at-once,
                       parallel == serial, PII at rest, append-only, wrong key
    oracle.py          independent re-implementation (no DB, no SQL) used as a test oracle
```
