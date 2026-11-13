"""Independent reference implementation used only by the tests.

Deliberately written a different way from the pipeline: no database, no SQL, its own
parsers (strptime instead of regexes), straight-line Python over in-memory dicts.
If the pipeline and the oracle agree byte-for-byte on generated data, a bug would
have to be made identically twice.
"""
from __future__ import annotations

import csv
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))


def norm_header(h):
    return re.sub(r"[\s_]+", " ", h.lower().strip())


def phone(raw):
    d = "".join(ch for ch in str(raw) if ch in "0123456789")
    if len(d) == 12 and d[:2] == "91":
        d = d[2:]
    if len(d) == 11 and d[0] == "0":
        d = d[1:]
    return "+91" + d if len(d) == 10 and d[0] in "6789" else None


def date_ok(s):
    for fmt, pat in (("%Y-%m-%d", r"\d{4}-\d\d-\d\d"), ("%d/%m/%Y", r"\d\d/\d\d/\d{4}"),
                     ("%d-%m-%Y", r"\d\d-\d\d-\d{4}"), ("%d-%b-%Y", r"\d\d-[A-Za-z]{3}-\d{4}")):
        if re.fullmatch(pat, s):
            try:
                return datetime.strptime(s, fmt).date().isoformat()
            except ValueError:
                return None
    return None


def decimal_ok(s):
    low = s.lower()
    for p in ("₹", "rs.", "rs", "inr"):
        if low.startswith(p):
            s = s[len(p):]
            break
    if s.startswith(" "):
        s = s[1:]
    if not re.fullmatch(r"[0-9]+(,[0-9]+)*(\.[0-9]+)?", s):
        return None
    return str(Decimal(s.replace(",", "")).quantize(Decimal("0.01"), ROUND_HALF_UP))


def ts(raw):
    if not isinstance(raw, str):
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(raw, fmt)
        except ValueError:
            continue
        if fmt.endswith("Z"):
            return dt.replace(tzinfo=timezone.utc)
        return dt if dt.tzinfo else dt.replace(tzinfo=IST)
    return None


def run(drops: list[Path], schema_dir: Path) -> dict[str, str]:
    schemas = {json.loads(p.read_text())["workflow_id"]: json.loads(p.read_text())
               for p in schema_dir.glob("*.json")}
    catalog = {}
    with open(schema_dir / "dispositions.csv", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            catalog[(r["workflow_id"], r["code"])] = (r["is_terminal"] == "true", r["is_success"] == "true")

    leads = {}            # (wf, phone) -> dict(batch, values, order)
    rejections = []
    q = defaultdict(int)
    reasons = defaultdict(int)
    events = {}           # event_id -> event (first seen)

    for drop in drops:
        for wf_dir in sorted((drop / "leads").iterdir()) if (drop / "leads").exists() else []:
            sch = schemas[wf_dir.name]
            fields = sch["fields"]
            lookup = {}
            for f in fields:
                for n in [f["name"]] + f.get("aliases", []):
                    lookup.setdefault(norm_header(n), f["name"])
            for path in sorted(wf_dir.glob("*.csv")):
                with open(path, encoding="utf-8-sig", newline="") as fh:
                    rows = list(csv.reader(fh))
                colmap = {}
                for i, h in enumerate(rows[0]):
                    n = lookup.get(norm_header(h))
                    if n and n not in colmap.values():
                        colmap[i] = n
                rn = 0
                for cells in rows[1:]:
                    if all(c.strip() == "" for c in cells):
                        continue
                    rn += 1
                    q["rows"] += 1
                    raw = {n: cells[i].strip() for i, n in colmap.items() if i < len(cells)}
                    vals, reason, warn = {}, None, 0
                    for f in fields:
                        v = raw.get(f["name"], "")
                        if v == "":
                            vals[f["name"]] = None
                            if f.get("required") and not reason:
                                reason = "missing_required:" + f["name"]
                            continue
                        t = f["type"]
                        nv = (v if t == "string" else phone(v) if t == "phone" else date_ok(v) if t == "date"
                              else decimal_ok(v) if t == "decimal"
                              else (v.lower() if v.lower() in f["values"] else None))
                        vals[f["name"]] = nv
                        if nv is None:
                            if t == "phone":
                                reason = reason or "invalid_phone"
                            else:
                                warn += 1
                    if reason:
                        rejections.append((wf_dir.name, path.stem, rn, reason))
                        reasons[reason] += 1
                        continue
                    q["warn"] += warn
                    key = (wf_dir.name, vals["phone"])
                    ref = next(f["name"] for f in fields if f.get("reference"))
                    if key not in leads:
                        leads[key] = {"batch": path.stem, "values": vals, "ref_field": ref}
                    else:
                        q["merged"] += 1
                        for k, v in vals.items():
                            if v is not None:
                                leads[key]["values"][k] = v
        for path in sorted((drop / "events").glob("*.jsonl")) if (drop / "events").exists() else []:
            for line in path.read_text(encoding="utf-8").split("\n"):
                if not line.strip():
                    continue
                q["ev_total"] += 1
                try:
                    e = json.loads(line)
                    assert isinstance(e, dict) and e.get("event_id")
                except Exception:
                    q["malformed"] += 1
                    continue
                if e["event_id"] in events:
                    q["dup"] += 1
                    continue
                events[e["event_id"]] = e

    # ---- link
    lead_of_event = {}
    call_lead = {}
    for eid, e in sorted(events.items()):
        if e.get("event_type") == "disposition.override":
            continue
        p = phone(e["phone"]) if e.get("phone") else None
        key = (e.get("workflow_id"), p)
        if p and key in leads:
            lead_of_event[eid] = key
    # call owner: lead of earliest linked initiated, else earliest linked event
    cand = defaultdict(list)
    for eid, key in lead_of_event.items():
        e = events[eid]
        cand[(e["workflow_id"], e["call_id"])].append(
            (e["event_type"] != "call.initiated", ts(e["occurred_at"]), eid, key))
    for ck, lst in cand.items():
        call_lead[ck] = sorted(lst, key=lambda x: (x[0], x[1], x[2]))[0][3]
    for eid, e in events.items():
        if e.get("event_type") == "disposition.override":
            ck = (e.get("workflow_id"), e.get("call_id"))
            if ck in call_lead:
                lead_of_event[eid] = call_lead[ck]
    q["orphans"] = len(events) - len(lead_of_event)
    q["unknown"] = sum(1 for eid in lead_of_event
                       if events[eid]["event_type"].startswith("disposition.")
                       and (events[eid]["workflow_id"], events[eid]["payload"].get("disposition_code")) not in catalog)

    # ---- calls
    calls = {}
    for eid, key in lead_of_event.items():
        e = events[eid]
        ck = (e["workflow_id"], e["call_id"])
        if call_lead.get(ck) != key:
            continue
        c = calls.setdefault(ck, {"lead": key, "init": None, "conn": False, "fail": False, "disp": []})
        t = e["event_type"]
        if t == "call.initiated":
            c["init"] = ts(e["occurred_at"]) if c["init"] is None else min(c["init"], ts(e["occurred_at"]))
        elif t == "call.connected":
            c["conn"] = True
        elif t == "call.telephony_failed":
            c["fail"] = True
        elif t in ("disposition.set", "disposition.override"):
            code = e["payload"].get("disposition_code")
            if (e["workflow_id"], code) in catalog:
                c["disp"].append((t == "disposition.override", ts(e["occurred_at"]), eid, code))
    calls = {k: v for k, v in calls.items() if v["init"] is not None}
    for ck, c in calls.items():
        c["eff"] = max(c["disp"])[3] if c["disp"] else None
        flags = catalog.get((ck[0], c["eff"]), (False, False))
        c["term"], c["succ"] = flags

    by_lead = defaultdict(list)
    for ck, c in calls.items():
        by_lead[c["lead"]].append((ck, c))

    lead_rows = []
    buckets = defaultdict(lambda: defaultdict(int))
    for key, ld in leads.items():
        cl = by_lead.get(key, [])
        if not cl:
            b = "yet_to_reach_out"
        elif any(c["term"] for _, c in cl):
            b = "completed"
        elif all(c["fail"] for _, c in cl):
            b = "in_progress_telephony_failed"
        else:
            b = "in_progress_dialed"
        buckets[(key[0], ld["batch"])][b] += 1
        last = max((c["init"] for _, c in cl), default=None)
        withd = sorted(((c["init"], ck[1], c["eff"]) for ck, c in cl if c["eff"]), reverse=True)
        lead_rows.append((key[0], ld["values"][ld["ref_field"]], ld["batch"], "+91******" + key[1][-4:], b,
                          str(len(cl)), str(sum(c["conn"] for _, c in cl)),
                          last.astimezone(IST).isoformat() if last else "",
                          withd[0][2] if withd else "",
                          "true" if any(c["succ"] for _, c in cl) else "false"))
    lead_rows.sort(key=lambda r: (r[0], r[1], r[2], r[3]))

    daily = defaultdict(lambda: [0, 0, set()])
    for ck, c in calls.items():
        d = daily[(ck[0], c["init"].astimezone(IST).date().isoformat())]
        d[0] += 1
        d[1] += c["conn"]
        if c["succ"]:
            d[2].add(c["lead"])

    def csv_text(header, rows):
        return "\n".join([",".join(header)] + [",".join(map(str, r)) for r in rows]) + "\n"

    order = ["yet_to_reach_out", "in_progress_telephony_failed", "in_progress_dialed", "completed"]
    out = {
        "batch_summary.csv": csv_text(
            ["workflow_id", "batch_id", "total_leads"] + order,
            [(wf, b, sum(c.values()), *[c[o] for o in order]) for (wf, b), c in sorted(buckets.items())]),
        "daily_overview.csv": csv_text(
            ["workflow_id", "date", "total_calls", "connected_calls", "connectivity_rate", "success_leads"],
            [(wf, d, v[0], v[1], f"{v[1] / v[0]:.4f}", len(v[2])) for (wf, d), v in sorted(daily.items())]),
        "lead_report.csv": csv_text(
            ["workflow_id", "external_ref", "batch_id", "phone_masked", "bucket", "total_calls",
             "connected_calls", "last_call_at", "current_disposition", "ever_success"], lead_rows),
        "rejections.csv": csv_text(["workflow_id", "batch_id", "row_number", "reason"], sorted(rejections)),
    }
    out["data_quality"] = {
        "lead_rows_total": q["rows"], "lead_rows_rejected": len(rejections),
        "rejections_by_reason": dict(sorted(reasons.items())),
        "duplicate_lead_rows_merged": q["merged"], "field_warnings": q["warn"],
        "events_total": q["ev_total"], "malformed_events": q["malformed"],
        "duplicate_events_dropped": q["dup"], "orphan_events": q["orphans"],
        "unknown_disposition_events": q["unknown"],
    }
    return out
