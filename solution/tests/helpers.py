"""Test helpers: build tiny drops on disk and run the real CLI against them."""
from __future__ import annotations

import csv
import io
import json
from pathlib import Path

from ledger.cli import main

MOTOR_HEADER = ["customer_name", "phone", "policy_number", "policy_expiry", "premium_amount",
                "preferred_language"]


def csv_text(header, rows) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


def write_drop(root: Path, name: str, leads: dict[str, dict[str, str]] | None = None,
               events: dict[str, list] | None = None) -> Path:
    """leads: {workflow_id: {filename: csv_text}}; events: {filename: [dict | raw str]}."""
    drop = root / name
    for wf, files in (leads or {}).items():
        d = drop / "leads" / wf
        d.mkdir(parents=True, exist_ok=True)
        for fn, text in files.items():
            (d / fn).write_text(text, encoding="utf-8", newline="")
    if events:
        d = drop / "events"
        d.mkdir(parents=True, exist_ok=True)
        for fn, lines in events.items():
            body = "\n".join(x if isinstance(x, str) else json.dumps(x) for x in lines) + "\n"
            (d / fn).write_text(body, encoding="utf-8", newline="")
    drop.mkdir(parents=True, exist_ok=True)
    return drop


class Pipeline:
    def __init__(self, tmp: Path):
        self.tmp = tmp
        self.state = tmp / "state"
        self.n_reports = 0

    def ingest(self, *paths: Path) -> int:
        return main(["ingest", *map(str, paths), "--state-dir", str(self.state), "--workers", "1"])

    def report(self) -> dict:
        self.n_reports += 1
        out = self.tmp / f"reports_{self.n_reports}"
        assert main(["report", "--out", str(out), "--state-dir", str(self.state)]) == 0
        res = {}
        for name in ("batch_summary", "daily_overview", "lead_report", "rejections"):
            with open(out / f"{name}.csv", newline="", encoding="utf-8") as fh:
                res[name] = list(csv.DictReader(fh))
        res["data_quality"] = json.loads((out / "data_quality.json").read_text())
        res["_dir"] = out
        return res


def ev(event_id, event_type, call_id, occurred_at, phone="9000000001", wf="motor_renewal", **payload):
    e = {"event_id": event_id, "event_type": event_type, "workflow_id": wf, "call_id": call_id,
         "occurred_at": occurred_at}
    if phone is not None:
        e["phone"] = phone
    e["payload"] = payload
    return e


def motor_lead(name="Asha Rao", phone="9876543210", ref="MOT/1", expiry="2026-12-01", premium="1000",
               lang="en"):
    return [name, phone, ref, expiry, premium, lang]
