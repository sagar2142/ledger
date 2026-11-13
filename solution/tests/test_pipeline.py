"""End-to-end: generated data, compared with the independent oracle; idempotency;
incremental == all-at-once; conflicts; PII at rest; append-only ledger."""
import base64
import csv
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

import oracle
from ledger.catalog import Catalog
from ledger.cli import DEFAULT_SCHEMAS, REPO_ROOT, main
from ledger.leads import map_header
from helpers import Pipeline

GENERATOR = REPO_ROOT / "assignment-a-data" / "tools" / "generate_data.py"
REPORT_FILES = ["batch_summary.csv", "daily_overview.csv", "lead_report.csv", "rejections.csv", "data_quality.json"]


@pytest.fixture(scope="module", params=[42, 7])
def generated(request, tmp_path_factory):
    out = tmp_path_factory.mktemp(f"gen{request.param}")
    subprocess.run([sys.executable, str(GENERATOR), "--seed", str(request.param), "--scale", "small",
                    "--out", str(out)], check=True, capture_output=True)
    return out


def _run(tmp: Path, *ingests: list[Path], workers: int = 1) -> tuple[Path, Path]:
    state = tmp / "state"
    for paths in ingests:
        assert main(["ingest", *map(str, paths), "--state-dir", str(state), "--workers", str(workers)]) == 0
    out = tmp / "reports"
    assert main(["report", "--out", str(out), "--state-dir", str(state)]) == 0
    return state, out


def _read(out: Path) -> dict[str, bytes]:
    return {f: (out / f).read_bytes() for f in REPORT_FILES}


def test_matches_independent_oracle(generated, tmp_path):
    _, out = _run(tmp_path, [generated / "drop_1"], [generated / "drop_2"])
    expected = oracle.run([generated / "drop_1", generated / "drop_2"], DEFAULT_SCHEMAS)
    for name in REPORT_FILES[:4]:
        assert (out / name).read_text(encoding="utf-8") == expected[name], name
    assert json.loads((out / "data_quality.json").read_text()) == expected["data_quality"]


def test_incremental_equals_all_at_once(generated, tmp_path):
    _, inc = _run(tmp_path / "inc", [generated / "drop_1"], [generated / "drop_2"])
    _, one = _run(tmp_path / "one", [generated / "drop_1", generated / "drop_2"])
    _, parent = _run(tmp_path / "parent", [generated])  # a directory of drops
    assert _read(inc) == _read(one) == _read(parent)


def test_parallel_parsing_is_identical_to_serial(generated, tmp_path):
    _, serial = _run(tmp_path / "serial", [generated])
    _, parallel = _run(tmp_path / "parallel", [generated], workers=3)
    assert _read(serial) == _read(parallel)


def _table_counts(db: Path) -> dict:
    conn = sqlite3.connect(db)
    try:
        return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("source_files", "leads", "lead_rows", "events", "event_rejects")}
    finally:
        conn.close()


def test_reingest_changes_nothing(generated, tmp_path):
    state, out = _run(tmp_path, [generated / "drop_1"], [generated / "drop_2"])
    before_reports, before_counts = _read(out), _table_counts(state / "ledger.db")
    conn = sqlite3.connect(state / "ledger.db")
    before_leads = conn.execute("SELECT * FROM leads ORDER BY lead_id").fetchall()
    conn.close()

    _, out2 = _run(tmp_path, [generated / "drop_1"], [generated / "drop_2"], [generated])
    assert _read(out2) == before_reports
    assert _table_counts(state / "ledger.db") == before_counts
    conn = sqlite3.connect(state / "ledger.db")
    assert conn.execute("SELECT * FROM leads ORDER BY lead_id").fetchall() == before_leads  # not even re-encrypted
    conn.close()


def test_report_reflects_state_between_drops(generated, tmp_path):
    """After drop_1 only, events for drop_2's leads are orphans; they stop being orphans later."""
    p = Pipeline(tmp_path)
    p.ingest(generated / "drop_1")
    r1 = p.report()["data_quality"]
    p.ingest(generated / "drop_2")
    r2 = p.report()["data_quality"]
    expected_1 = oracle.run([generated / "drop_1"], DEFAULT_SCHEMAS)["data_quality"]
    assert r1 == expected_1
    assert r2["orphan_events"] < r1["orphan_events"] + (r2["events_total"] - r1["events_total"])


def test_conflicting_redelivery_is_refused(generated, tmp_path):
    drop = tmp_path / "drop_1"
    shutil.copytree(generated / "drop_1", drop)
    p = Pipeline(tmp_path)
    assert p.ingest(drop) == 0
    before = _table_counts(p.state / "ledger.db")
    f = drop / "leads" / "motor_renewal" / "batch_001.csv"
    f.write_text(f.read_text(encoding="utf-8") + "Extra Person,9123456789,MOT/X,,,\n", encoding="utf-8")
    assert p.ingest(drop) == 1
    assert _table_counts(p.state / "ledger.db") == before


def test_no_plaintext_pii_at_rest(generated, tmp_path):
    state, _ = _run(tmp_path, [generated / "drop_1"], [generated / "drop_2"])
    names, phones = set(), set()
    catalog = Catalog.load(DEFAULT_SCHEMAS)
    for f in generated.glob("drop_*/leads/*/*.csv"):
        schema = catalog.schemas[f.parent.name]
        with open(f, encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        col = {v: k for k, v in map_header(schema, rows[0]).items()}["customer_name"]
        names.update(r[col].strip() for r in rows[1:] if len(r) > col)
    for f in generated.glob("drop_*/events/*.jsonl"):
        for line in f.read_text(encoding="utf-8").splitlines():
            try:
                phones.add("".join(c for c in json.loads(line).get("phone", "") if c.isdigit())[-10:])
            except (ValueError, AttributeError):
                pass
    blob = b"".join(p.read_bytes() for p in state.glob("ledger.db*"))
    leaked_names = [n for n in names if len(n) > 6 and n.encode() in blob]
    leaked_phones = [p for p in phones if len(p) == 10 and p.encode() in blob]
    assert len(names) > 400 and len(phones) > 1000  # the check really looked at something
    assert not leaked_names and not leaked_phones


def test_pii_is_recoverable_with_key(generated, tmp_path):
    from ledger.crypto import PiiVault
    state, _ = _run(tmp_path, [generated / "drop_1"])
    vault = PiiVault.load(state / "secret.key")
    conn = sqlite3.connect(state / "ledger.db")
    last4, pii = conn.execute("SELECT phone_last4, pii FROM leads LIMIT 1").fetchone()
    tokens = json.loads(pii)
    phone = vault.decrypt(tokens["phone"], "phone")
    assert phone.startswith("+91") and phone.endswith(last4)
    assert vault.decrypt(tokens["customer_name"], "customer_name")
    with pytest.raises(Exception):  # field name is authenticated: tokens can't be swapped between columns
        vault.decrypt(tokens["phone"], "customer_name")


def test_ledger_is_append_only(generated, tmp_path):
    state, _ = _run(tmp_path, [generated / "drop_1"])
    conn = sqlite3.connect(state / "ledger.db")
    for sql in ("UPDATE events SET event_type = 'x'", "DELETE FROM events",
                "DELETE FROM lead_rows", "UPDATE source_files SET content_sha256 = 'x'"):
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute(sql)


def test_wrong_key_is_refused(generated, tmp_path, monkeypatch):
    state, _ = _run(tmp_path, [generated / "drop_1"])
    monkeypatch.setenv("LEDGER_SECRET", base64.b64encode(b"x" * 32).decode())
    assert main(["report", "--out", str(tmp_path / "r2"), "--state-dir", str(state)]) == 1
