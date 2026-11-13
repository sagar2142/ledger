

from ledger.catalog import Catalog
from ledger.cli import DEFAULT_SCHEMAS
from ledger.leads import map_header, validate_row
from helpers import MOTOR_HEADER, Pipeline, csv_text, motor_lead, write_drop

CATALOG = Catalog.load(DEFAULT_SCHEMAS)
MOTOR = CATALOG.schemas["motor_renewal"]


def row(**kw):
    base = dict(zip(MOTOR_HEADER, motor_lead()))
    base.update(kw)
    return base


class TestValidateRow:
    def test_valid_row_normalised(self):
        r = validate_row(MOTOR, row(phone="+91 98765 43210", premium_amount="₹1,000", preferred_language=" HI ",
                                    policy_expiry="01-Dec-2026"))
        assert not r.rejected and r.warnings == 0
        assert r.values == {"customer_name": "Asha Rao", "phone": "+919876543210", "policy_number": "MOT/1",
                            "policy_expiry": "2026-12-01", "premium_amount": "1000.00",
                            "preferred_language": "hi"}

    def test_first_failure_in_schema_order_wins(self):
        # customer_name comes before phone in the schema
        assert validate_row(MOTOR, row(customer_name="  ", phone="N/A")).reason == "missing_required:customer_name"
        # phone comes before policy_number
        assert validate_row(MOTOR, row(phone="12345", policy_number="")).reason == "invalid_phone"
        assert validate_row(MOTOR, row(phone="")).reason == "missing_required:phone"
        assert validate_row(MOTOR, row(policy_number="")).reason == "missing_required:policy_number"

    def test_optional_invalid_is_null_plus_warning(self):
        r = validate_row(MOTOR, row(policy_expiry="31/02/2026", premium_amount="N/A", preferred_language="Hindi"))
        assert not r.rejected
        assert r.warnings == 3
        assert r.values["policy_expiry"] is None and r.values["premium_amount"] is None

    def test_optional_missing_is_not_a_warning(self):
        r = validate_row(MOTOR, row(policy_expiry="", premium_amount=" ", preferred_language=""))
        assert r.warnings == 0

    def test_warnings_not_counted_on_rejected_rows(self):
        r = validate_row(MOTOR, row(phone="bad", policy_expiry="soon"))
        assert r.rejected and r.warnings == 0

    def test_missing_column_counts_as_missing(self):
        raw = row()
        del raw["policy_number"]
        assert validate_row(MOTOR, raw).reason == "missing_required:policy_number"


def test_header_mapping_aliases_reordered_extra_and_duplicates():
    header = ["Language", "Insured Name", "Policy No", "Mobile No", "agent_notes", "PHONE", "Expiry_Date", "Premium"]
    assert map_header(MOTOR, header) == {
        0: "preferred_language", 1: "customer_name", 2: "policy_number", 3: "phone",
        6: "policy_expiry", 7: "premium_amount",  # agent_notes ignored; second phone column ignored
    }


# ------------------------------------------------------------------ through the real pipeline

def run(tmp_path, *drops):
    p = Pipeline(tmp_path)
    for d in drops:
        assert p.ingest(d) == 0
    return p.report()


def test_blank_rows_skipped_and_row_numbers(tmp_path):
    text = csv_text(MOTOR_HEADER, [
        motor_lead(phone="9000000001", ref="A"),
        ["", "  ", "", "", "", ""],                      # blank: skipped, not counted
        motor_lead(phone="bad", ref="B"),                # row 2
        [],                                              # blank
        motor_lead(name="", phone="9000000003", ref="C"),  # row 3
    ])
    rep = run(tmp_path, write_drop(tmp_path, "drop_1", leads={"motor_renewal": {"batch_001.csv": text}}))
    assert [(r["row_number"], r["reason"]) for r in rep["rejections"]] == [
        ("2", "invalid_phone"), ("3", "missing_required:customer_name")]
    dq = rep["data_quality"]
    assert dq["lead_rows_total"] == 3 and dq["lead_rows_rejected"] == 2
    assert dq["rejections_by_reason"] == {"invalid_phone": 1, "missing_required:customer_name": 1}


def test_merge_last_non_null_wins_and_batch_is_permanent(tmp_path):
    d1 = write_drop(tmp_path, "drop_1", leads={"motor_renewal": {
        "batch_001.csv": csv_text(MOTOR_HEADER, [motor_lead(phone="9000000001", ref="A", lang="")]),
        "batch_002.csv": csv_text(MOTOR_HEADER, [
            motor_lead(phone="+91 90000 00001", ref="A2", premium="bad", lang="ta"),  # dup, 1 warning
            motor_lead(phone="9000000001", ref="", lang="hi"),  # rejected: does not merge
        ]),
    }})
    d2 = write_drop(tmp_path, "drop_2", leads={"motor_renewal": {
        # renamed + reordered columns, extra column
        "batch_003.csv": csv_text(["Mobile No", "Policy No", "Insured Name", "notes"],
                                  [["09000000001", "A3", "New Name", "x"]]),
    }})
    p = Pipeline(tmp_path)
    p.ingest(d1)
    p.ingest(d2)
    rep = p.report()
    [lead] = rep["lead_report"]
    assert lead["batch_id"] == "batch_001"          # first valid row decides, permanently
    assert lead["external_ref"] == "A3"             # last write wins for non-null values
    dq = rep["data_quality"]
    assert dq["duplicate_lead_rows_merged"] == 2
    assert dq["field_warnings"] == 1
    assert dq["lead_rows_rejected"] == 1

    # attributes: language from batch_002 survives batch_003's missing column; premium stays from batch_001
    import json
    import sqlite3
    conn = sqlite3.connect(p.state / "ledger.db")
    attrs = json.loads(conn.execute("SELECT attributes FROM leads").fetchone()[0])
    assert attrs == {"policy_number": "A3", "policy_expiry": "2026-12-01", "premium_amount": "1000.00",
                     "preferred_language": "ta"}
    assert rep["batch_summary"] == [
        {"workflow_id": "motor_renewal", "batch_id": b, "total_leads": n, "yet_to_reach_out": n,
         "in_progress_telephony_failed": "0", "in_progress_dialed": "0", "completed": "0"}
        for b, n in (("batch_001", "1"), ("batch_002", "0"), ("batch_003", "0"))]


def test_default_applied_after_merge(tmp_path):
    import json
    import sqlite3
    d1 = write_drop(tmp_path, "drop_1", leads={"motor_renewal": {
        "batch_001.csv": csv_text(MOTOR_HEADER, [motor_lead(phone="9000000001", lang=""),
                                                 motor_lead(phone="9000000002", lang="Hindi"),
                                                 motor_lead(phone="9000000003", lang=""),
                                                 motor_lead(phone="9000000003", lang="mr")]),
    }})
    p = Pipeline(tmp_path)
    p.ingest(d1)
    conn = sqlite3.connect(p.state / "ledger.db")
    langs = [json.loads(a)["preferred_language"] for (a,) in conn.execute("SELECT attributes FROM leads ORDER BY lead_id")]
    assert langs == ["en", "en", "mr"]


def test_unknown_workflow_directory_fails_loudly(tmp_path):
    d = write_drop(tmp_path, "drop_1", leads={"nope": {"batch_001.csv": csv_text(MOTOR_HEADER, [motor_lead()])}})
    assert Pipeline(tmp_path).ingest(d) == 1
