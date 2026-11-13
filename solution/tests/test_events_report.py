"""Event linking, effective disposition, buckets and report formatting, through the real pipeline."""

from helpers import MOTOR_HEADER, Pipeline, csv_text, ev, motor_lead, write_drop

P1, P2, P3 = "9000000001", "9000000002", "9000000003"


def leads_drop(tmp_path, name="drop_1", phones=(P1,), batch="batch_001.csv"):
    rows = [motor_lead(phone=p, ref=f"REF-{p[-1]}") for p in phones]
    return write_drop(tmp_path, name, leads={"motor_renewal": {batch: csv_text(MOTOR_HEADER, rows)}})


def run(tmp_path, events, phones=(P1,)):
    leads_drop(tmp_path, phones=phones)
    write_drop(tmp_path, "drop_1", events={"events_0001.jsonl": events})
    p = Pipeline(tmp_path)
    assert p.ingest(tmp_path / "drop_1") == 0
    rep = p.report()
    rep["by_ref"] = {r["external_ref"]: r for r in rep["lead_report"]}
    return rep


T0 = "2026-10-03T10:00:00+05:30"


class TestEffectiveDisposition:
    def test_override_beats_later_set(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.initiated", "c1", T0),
            ev("e2", "call.connected", "c1", "2026-10-03T10:00:05+05:30"),
            ev("e3", "disposition.override", "c1", "2026-10-03T11:00:00+05:30", phone=None,
               disposition_code="renewed", overridden_by="sup", reason="qa"),
            ev("e4", "disposition.set", "c1", "2026-10-03T12:00:00+05:30", disposition_code="not_interested"),
        ])
        lead = rep["by_ref"]["REF-1"]
        assert lead["current_disposition"] == "renewed"
        assert lead["ever_success"] == "true"
        assert lead["bucket"] == "completed"

    def test_latest_override_by_occurred_at_across_timezones(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.initiated", "c1", T0),
            ev("e2", "disposition.set", "c1", "2026-10-03T10:05:00+05:30", disposition_code="renewed"),
            # 06:00Z = 11:30 IST: later than the naive 11:00 IST override even though its id sorts first
            ev("e3", "disposition.override", "c1", "2026-10-03T06:00:00Z", phone=None,
               disposition_code="callback_requested"),
            ev("e4", "disposition.override", "c1", "2026-10-03 11:00:00", phone=None,
               disposition_code="not_interested"),
        ])
        assert rep["by_ref"]["REF-1"]["current_disposition"] == "callback_requested"
        assert rep["by_ref"]["REF-1"]["bucket"] == "in_progress_dialed"

    def test_unknown_codes_are_ignored_and_counted(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.initiated", "c1", T0),
            ev("e2", "disposition.set", "c1", "2026-10-03T10:05:00+05:30", disposition_code="payment_link_sent"),
            ev("e3", "disposition.set", "c1", "2026-10-03T10:06:00+05:30", disposition_code="RENEWD"),
            ev("e4", "disposition.override", "c1", "2026-10-03T12:00:00+05:30", phone=None,
               disposition_code="feedback_captured"),  # valid code, but for another workflow
        ])
        assert rep["by_ref"]["REF-1"]["current_disposition"] == "payment_link_sent"
        assert rep["data_quality"]["unknown_disposition_events"] == 2

    def test_no_disposition(self, tmp_path):
        rep = run(tmp_path, [ev("e1", "call.initiated", "c1", T0),
                             ev("e2", "disposition.set", "c1", T0, disposition_code="unknown")])
        lead = rep["by_ref"]["REF-1"]
        assert lead["current_disposition"] == "" and lead["ever_success"] == "false"


class TestBuckets:
    def test_all_four(self, tmp_path):
        rep = run(tmp_path, phones=(P1, P2, P3, "9000000004"), events=[
            # P1: no calls -> yet_to_reach_out
            # P2: every call telephony-failed
            ev("a1", "call.initiated", "c2a", T0, phone=P2),
            ev("a2", "call.telephony_failed", "c2a", T0, phone=P2, reason="sip_503"),
            ev("a3", "call.initiated", "c2b", "2026-10-04T10:00:00+05:30", phone=P2),
            ev("a4", "call.telephony_failed", "c2b", "2026-10-04T10:00:01+05:30", phone=P2),
            # P3: one failed, one unanswered -> dialed
            ev("b1", "call.initiated", "c3a", T0, phone=P3),
            ev("b2", "call.telephony_failed", "c3a", T0, phone=P3),
            ev("b3", "call.initiated", "c3b", T0, phone=P3),
            ev("b4", "call.ended", "c3b", T0, phone=P3, duration_sec=0, end_reason="no_answer"),
            # P4: failed calls + one terminal disposition -> completed wins over telephony_failed
            ev("d1", "call.initiated", "c4a", T0, phone="9000000004"),
            ev("d2", "call.telephony_failed", "c4a", T0, phone="9000000004"),
            ev("d3", "call.initiated", "c4b", T0, phone="9000000004"),
            ev("d4", "disposition.set", "c4b", T0, phone="9000000004", disposition_code="wrong_number"),
        ])
        buckets = {ref: r["bucket"] for ref, r in rep["by_ref"].items()}
        assert buckets == {"REF-1": "yet_to_reach_out", "REF-2": "in_progress_telephony_failed",
                           "REF-3": "in_progress_dialed", "REF-4": "completed"}
        assert rep["batch_summary"][0] == {
            "workflow_id": "motor_renewal", "batch_id": "batch_001", "total_leads": "4", "yet_to_reach_out": "1",
            "in_progress_telephony_failed": "1", "in_progress_dialed": "1", "completed": "1"}

    def test_call_without_initiated_is_not_counted(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.connected", "c1", T0),
            ev("e2", "disposition.set", "c1", T0, disposition_code="renewed"),
        ])
        lead = rep["by_ref"]["REF-1"]
        assert (lead["total_calls"], lead["bucket"], lead["ever_success"]) == ("0", "yet_to_reach_out", "false")
        assert rep["daily_overview"] == []
        assert rep["data_quality"]["orphan_events"] == 0  # linked, just not a counted call


class TestLinking:
    def test_orphan_until_lead_arrives_in_later_drop(self, tmp_path):
        leads_drop(tmp_path, "drop_1", phones=(P1,))
        write_drop(tmp_path, "drop_1", events={"events_0001.jsonl": [
            ev("e1", "call.initiated", "c1", T0, phone=P2),
            ev("e2", "call.connected", "c1", T0, phone="+91 90000 00002"),
            ev("e3", "disposition.override", "c1", T0, phone=None, disposition_code="renewed"),
            ev("e4", "call.initiated", "c9", T0, phone="12345"),  # invalid phone: orphan forever
        ]})
        leads_drop(tmp_path, "drop_2", phones=(P2,), batch="batch_002.csv")
        p = Pipeline(tmp_path)
        p.ingest(tmp_path / "drop_1")
        r1 = p.report()
        assert r1["data_quality"]["orphan_events"] == 4
        assert {r["external_ref"] for r in r1["lead_report"]} == {"REF-1"}
        p.ingest(tmp_path / "drop_2")
        r2 = p.report()
        assert r2["data_quality"]["orphan_events"] == 1
        lead = {r["external_ref"]: r for r in r2["lead_report"]}["REF-2"]
        assert (lead["total_calls"], lead["connected_calls"], lead["current_disposition"]) == ("1", "1", "renewed")

    def test_override_for_orphan_call_is_orphan(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.initiated", "c1", T0, phone=P3),  # never uploaded
            ev("e2", "disposition.override", "c1", T0, phone=None, disposition_code="renewed"),
            ev("e3", "disposition.set", "c1", T0, phone=P3, disposition_code="BAD"),  # orphan, not unknown
        ])
        dq = rep["data_quality"]
        assert dq["orphan_events"] == 3 and dq["unknown_disposition_events"] == 0

    def test_workflow_is_part_of_identity(self, tmp_path):
        rep = run(tmp_path, [ev("e1", "call.initiated", "c1", T0, wf="policy_feedback")])
        assert rep["data_quality"]["orphan_events"] == 1

    def test_malformed_and_duplicates(self, tmp_path):
        good = ev("e1", "call.initiated", "c1", T0)
        leads_drop(tmp_path, "drop_1")
        write_drop(tmp_path, "drop_1", events={"events_0001.jsonl": [
            good, good, '{"event_id": "e2", "event_ty', "not json", '{"no_id": 1}', '[1, 2]',
            '{"event_id": ""}', "   ",
        ]})
        write_drop(tmp_path, "drop_2", events={"events_1001.jsonl": [good]})  # duplicate across drops
        p = Pipeline(tmp_path)
        p.ingest(tmp_path / "drop_1")
        p.ingest(tmp_path / "drop_2")
        dq = p.report()["data_quality"]
        assert (dq["events_total"], dq["malformed_events"], dq["duplicate_events_dropped"]) == (8, 5, 2)


class TestReportFormatting:
    def test_daily_overview_uses_ist_dates_and_distinct_success_leads(self, tmp_path):
        rep = run(tmp_path, phones=(P1, P2), events=[
            # 2026-10-03T19:00Z = 2026-10-04 00:30 IST
            ev("e1", "call.initiated", "c1", "2026-10-03T19:00:00Z"),
            ev("e2", "call.connected", "c1", "2026-10-03T19:00:10Z"),
            ev("e3", "disposition.set", "c1", "2026-10-03T19:05:00Z", disposition_code="callback_requested"),
            ev("e4", "call.initiated", "c2", "2026-10-04 09:00:00"),
            ev("e5", "call.connected", "c2", "2026-10-04 09:00:05"),
            ev("e6", "disposition.set", "c2", "2026-10-04 09:05:00", disposition_code="renewed"),
            ev("e7", "call.initiated", "c3", "2026-10-04 10:00:00", phone=P2),
            ev("e8", "call.initiated", "c4", "2026-10-03T23:59:59+05:30", phone=P2),
        ])
        assert rep["daily_overview"] == [
            {"workflow_id": "motor_renewal", "date": "2026-10-03", "total_calls": "1", "connected_calls": "0",
             "connectivity_rate": "0.0000", "success_leads": "0"},
            {"workflow_id": "motor_renewal", "date": "2026-10-04", "total_calls": "3", "connected_calls": "2",
             "connectivity_rate": "0.6667", "success_leads": "1"},
        ]
        lead = rep["by_ref"]["REF-1"]
        assert lead["last_call_at"] == "2026-10-04T09:00:00+05:30"
        assert lead["phone_masked"] == "+91******0001"
        assert (lead["total_calls"], lead["connected_calls"]) == ("2", "2")
        # current disposition comes from the most recent call that has one
        assert lead["current_disposition"] == "renewed"

    def test_current_disposition_skips_newer_calls_without_one(self, tmp_path):
        rep = run(tmp_path, [
            ev("e1", "call.initiated", "c1", "2026-10-03 09:00:00"),
            ev("e2", "disposition.set", "c1", "2026-10-03 09:05:00", disposition_code="callback_requested"),
            ev("e3", "call.initiated", "c2", "2026-10-05 09:00:00"),
            ev("e4", "call.ended", "c2", "2026-10-05 09:00:30", duration_sec=0, end_reason="busy"),
        ])
        lead = rep["by_ref"]["REF-1"]
        assert lead["current_disposition"] == "callback_requested"
        assert lead["last_call_at"] == "2026-10-05T09:00:00+05:30"

    def test_csv_shape(self, tmp_path):
        run(tmp_path, [ev("e1", "call.initiated", "c1", T0)])
        out = tmp_path / "reports_1"
        assert sorted(p.name for p in out.iterdir()) == [
            "batch_summary.csv", "daily_overview.csv", "data_quality.json", "lead_report.csv", "rejections.csv"]
        text = (out / "lead_report.csv").read_bytes()
        assert b"\r" not in text and text.startswith(b"workflow_id,external_ref,batch_id,phone_masked,bucket,")
