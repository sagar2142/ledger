"""Report generation. All derivation and aggregation happens in SQL over the ledger;
Python only formats values and writes files.

Derivation pipeline (temp tables, rebuilt on every report run):

    linked       events that resolve to a lead.
                 * non-override events: (workflow_id, phone_hash) = lead identity
                 * disposition.override: via call_owner on (workflow_id, call_id)
                 events not in `linked` are orphans (quarantined: in the ledger, out of reports)
    call_owner   the lead a call belongs to: the lead of its earliest linked call.initiated,
                 else of its earliest linked phone-bearing event
    call_events  linked events of each call that belong to the call's owner
    call_disposition  effective disposition per call
    calls        one row per call that has a linked call.initiated, with connected /
                 telephony_failed flags and its effective disposition
    lead_facts   one row per lead: counts, bucket, current disposition, ever_success
"""
from __future__ import annotations

import csv
import json
import os
import sqlite3
from pathlib import Path

from .normalize import epoch_us_to_ist_iso, mask_phone

IST_OFFSET_SECONDS = 19800

DERIVE_SQL = f"""
DROP TABLE IF EXISTS temp.linked;
DROP TABLE IF EXISTS temp.call_owner;
DROP TABLE IF EXISTS temp.call_events;
DROP TABLE IF EXISTS temp.call_disposition;
DROP TABLE IF EXISTS temp.calls;
DROP TABLE IF EXISTS temp.lead_facts;

CREATE TEMP TABLE linked AS
SELECT e.event_seq, e.event_id, e.event_type, e.workflow_id, e.call_id,
       e.occurred_at_us, e.disposition_code, l.lead_id
FROM events e
JOIN leads l ON l.workflow_id = e.workflow_id AND l.phone_hash = e.phone_hash
WHERE e.event_type IS NOT 'disposition.override';

-- Owner = lead of the call's earliest linked call.initiated ...
CREATE TEMP TABLE call_owner AS
SELECT workflow_id, call_id, lead_id FROM (
    SELECT workflow_id, call_id, lead_id,
           ROW_NUMBER() OVER (PARTITION BY workflow_id, call_id
                              ORDER BY occurred_at_us IS NULL, occurred_at_us, event_id) AS rn
    FROM linked
    WHERE call_id IS NOT NULL AND event_type = 'call.initiated'
)
WHERE rn = 1;
CREATE UNIQUE INDEX temp.call_owner_pk ON call_owner (workflow_id, call_id);

-- ... else (no linked initiated) of its earliest linked phone-bearing event. Such calls are
-- never counted, but this still decides whether their overrides are orphans.
INSERT INTO call_owner
SELECT workflow_id, call_id, lead_id FROM (
    SELECT x.workflow_id, x.call_id, x.lead_id,
           ROW_NUMBER() OVER (PARTITION BY x.workflow_id, x.call_id
                              ORDER BY x.occurred_at_us IS NULL, x.occurred_at_us, x.event_id) AS rn
    FROM linked x
    WHERE x.call_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM call_owner co
                       WHERE co.workflow_id = x.workflow_id AND co.call_id = x.call_id)
)
WHERE rn = 1;

INSERT INTO linked
SELECT e.event_seq, e.event_id, e.event_type, e.workflow_id, e.call_id,
       e.occurred_at_us, e.disposition_code, co.lead_id
FROM events e
JOIN call_owner co ON co.workflow_id = e.workflow_id AND co.call_id = e.call_id
WHERE e.event_type = 'disposition.override';

-- Only events linked to the call's owning lead contribute to the call.
CREATE TEMP TABLE call_events AS
SELECT x.* FROM linked x
JOIN call_owner co ON co.workflow_id = x.workflow_id AND co.call_id = x.call_id AND co.lead_id = x.lead_id;

-- Effective disposition: latest known override, else latest known set (unknown codes ignored).
CREATE TEMP TABLE call_disposition AS
SELECT workflow_id, call_id, disposition_code FROM (
    SELECT x.workflow_id, x.call_id, x.disposition_code,
           ROW_NUMBER() OVER (PARTITION BY x.workflow_id, x.call_id
                              ORDER BY x.event_type = 'disposition.override' DESC,
                                       x.occurred_at_us IS NULL, x.occurred_at_us DESC,
                                       x.event_id DESC) AS rn
    FROM call_events x
    JOIN dispositions d ON d.workflow_id = x.workflow_id AND d.code = x.disposition_code
    WHERE x.event_type IN ('disposition.set', 'disposition.override')
)
WHERE rn = 1;
CREATE UNIQUE INDEX temp.call_disposition_pk ON call_disposition (workflow_id, call_id);

-- A call counts only if it has a linked call.initiated with a usable timestamp.
CREATE TEMP TABLE calls AS
SELECT f.workflow_id, f.call_id, f.lead_id, f.initiated_at, f.connected, f.telephony_failed,
       cd.disposition_code                AS disposition,
       COALESCE(d.is_terminal, 0)         AS is_terminal,
       COALESCE(d.is_success, 0)          AS is_success,
       date(f.initiated_at / 1000000 + {IST_OFFSET_SECONDS}, 'unixepoch') AS call_date
FROM (
    SELECT workflow_id, call_id, lead_id,
           MIN(CASE WHEN event_type = 'call.initiated' THEN occurred_at_us END) AS initiated_at,
           MAX(event_type IS 'call.connected')        AS connected,
           MAX(event_type IS 'call.telephony_failed') AS telephony_failed
    FROM call_events
    GROUP BY workflow_id, call_id
) f
LEFT JOIN call_disposition cd ON cd.workflow_id = f.workflow_id AND cd.call_id = f.call_id
LEFT JOIN dispositions d ON d.workflow_id = f.workflow_id AND d.code = cd.disposition_code
WHERE f.initiated_at IS NOT NULL;
CREATE INDEX temp.calls_lead ON calls (lead_id, initiated_at);

CREATE TEMP TABLE lead_facts AS
SELECT l.lead_id, l.workflow_id, l.external_ref, l.batch_id, l.phone_last4,
       COUNT(c.call_id)                   AS total_calls,
       COALESCE(SUM(c.connected), 0)      AS connected_calls,
       MAX(c.initiated_at)                AS last_call_at,
       COALESCE(MAX(c.is_success), 0)     AS ever_success,
       CASE
           WHEN COUNT(c.call_id) = 0        THEN 'yet_to_reach_out'
           WHEN MAX(c.is_terminal) = 1      THEN 'completed'
           WHEN MIN(c.telephony_failed) = 1 THEN 'in_progress_telephony_failed'
           ELSE 'in_progress_dialed'
       END                                AS bucket,
       (SELECT c2.disposition FROM calls c2
         WHERE c2.lead_id = l.lead_id AND c2.disposition IS NOT NULL
         ORDER BY c2.initiated_at DESC, c2.call_id DESC LIMIT 1) AS current_disposition
FROM leads l
LEFT JOIN calls c ON c.lead_id = l.lead_id
GROUP BY l.lead_id;
"""

BUCKETS = ("yet_to_reach_out", "in_progress_telephony_failed", "in_progress_dialed", "completed")

BATCH_SUMMARY_SQL = f"""
SELECT sf.workflow_id, sf.batch_id, COUNT(lf.lead_id),
       {", ".join(f"COALESCE(SUM(lf.bucket = '{b}'), 0)" for b in BUCKETS)}
FROM source_files sf
LEFT JOIN lead_facts lf ON lf.workflow_id = sf.workflow_id AND lf.batch_id = sf.batch_id
WHERE sf.kind = 'leads'
GROUP BY sf.workflow_id, sf.batch_id
ORDER BY sf.workflow_id, sf.batch_id
"""

DAILY_SQL = """
SELECT workflow_id, call_date, COUNT(*), SUM(connected),
       COUNT(DISTINCT CASE WHEN is_success = 1 THEN lead_id END)
FROM calls
GROUP BY workflow_id, call_date
ORDER BY workflow_id, call_date
"""

LEAD_REPORT_SQL = """
SELECT workflow_id, external_ref, batch_id, phone_last4, bucket, total_calls, connected_calls,
       last_call_at, current_disposition, ever_success
FROM lead_facts
ORDER BY workflow_id, external_ref, batch_id, phone_last4, lead_id
"""

REJECTIONS_SQL = """
SELECT sf.workflow_id, sf.batch_id, r.row_number, r.reason
FROM lead_rows r JOIN source_files sf ON sf.file_id = r.file_id
WHERE r.outcome = 'rejected'
ORDER BY sf.workflow_id, sf.batch_id, r.row_number
"""

QUALITY_SQL = """
SELECT
  (SELECT COUNT(*) FROM lead_rows),
  (SELECT COUNT(*) FROM lead_rows WHERE outcome = 'rejected'),
  (SELECT COUNT(*) FROM lead_rows WHERE outcome = 'merged'),
  (SELECT COALESCE(SUM(field_warnings), 0) FROM lead_rows),
  (SELECT COUNT(*) FROM events) + (SELECT COUNT(*) FROM event_rejects),
  (SELECT COUNT(*) FROM event_rejects WHERE kind = 'malformed'),
  (SELECT COUNT(*) FROM event_rejects WHERE kind = 'duplicate'),
  (SELECT COUNT(*) FROM events) - (SELECT COUNT(*) FROM linked),
  (SELECT COUNT(*) FROM linked x
    WHERE substr(x.event_type, 1, 12) = 'disposition.'
      AND NOT EXISTS (SELECT 1 FROM dispositions d
                       WHERE d.workflow_id = x.workflow_id AND d.code = x.disposition_code))
"""

REASONS_SQL = """
SELECT reason, COUNT(*) FROM lead_rows WHERE outcome = 'rejected' GROUP BY reason ORDER BY reason
"""


def _bool(v) -> str:
    return "true" if v else "false"


def _write_csv(path: Path, header: list[str], rows) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    os.replace(tmp, path)  # atomic: readers never see a half-written report


def _write_json(path: Path, doc: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=2)
        fh.write("\n")
    os.replace(tmp, path)


def derive(conn: sqlite3.Connection) -> None:
    # Statement by statement: executescript() would COMMIT the caller's snapshot transaction.
    for stmt in DERIVE_SQL.split(";\n"):
        if stmt.strip():
            conn.execute(stmt)


def data_quality(conn: sqlite3.Connection) -> dict:
    (rows_total, rejected, merged, warnings, ev_total, malformed, dups, orphans,
     unknown) = conn.execute(QUALITY_SQL).fetchone()
    return {
        "lead_rows_total": rows_total,
        "lead_rows_rejected": rejected,
        "rejections_by_reason": {r: n for r, n in conn.execute(REASONS_SQL)},
        "duplicate_lead_rows_merged": merged,
        "field_warnings": warnings,
        "events_total": ev_total,
        "malformed_events": malformed,
        "duplicate_events_dropped": dups,
        "orphan_events": orphans,
        "unknown_disposition_events": unknown,
    }


def write_reports(conn: sqlite3.Connection, out_dir: Path) -> dict[str, int]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    # Read everything inside one transaction so all five files reflect the same snapshot.
    conn.execute("BEGIN")
    try:
        derive(conn)
        batch = conn.execute(BATCH_SUMMARY_SQL).fetchall()
        daily = [(wf, d, total, conn_, f"{conn_ / total:.4f}", succ)
                 for wf, d, total, conn_, succ in conn.execute(DAILY_SQL)]
        leads = [(wf, ref, b, mask_phone(last4), bucket, tc, cc,
                  epoch_us_to_ist_iso(last) if last is not None else "",
                  disp or "", _bool(ever))
                 for wf, ref, b, last4, bucket, tc, cc, last, disp, ever in conn.execute(LEAD_REPORT_SQL)]
        rejections = conn.execute(REJECTIONS_SQL).fetchall()
        quality = data_quality(conn)
    finally:
        conn.execute("COMMIT")

    _write_csv(out_dir / "batch_summary.csv",
               ["workflow_id", "batch_id", "total_leads", *BUCKETS], batch)
    _write_csv(out_dir / "daily_overview.csv",
               ["workflow_id", "date", "total_calls", "connected_calls", "connectivity_rate", "success_leads"],
               daily)
    _write_csv(out_dir / "lead_report.csv",
               ["workflow_id", "external_ref", "batch_id", "phone_masked", "bucket", "total_calls",
                "connected_calls", "last_call_at", "current_disposition", "ever_success"], leads)
    _write_csv(out_dir / "rejections.csv", ["workflow_id", "batch_id", "row_number", "reason"], rejections)
    _write_json(out_dir / "data_quality.json", quality)
    return {"batch_summary": len(batch), "daily_overview": len(daily), "lead_report": len(leads),
            "rejections": len(rejections)}
