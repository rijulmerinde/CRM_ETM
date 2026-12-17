import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from crm_etl.pipeline import normalize_phone, parse_amount, parse_date, _prepare_leads, _child, run_pipeline


def lead_frame(rows):
    return pd.DataFrame(rows, columns=["lead_id", "first_name", "last_name", "email", "phone", "company", "company_size", "industry", "country", "source", "lead_status", "created_date", "owner"])


def test_phone_and_amount_boundaries():
    assert normalize_phone(" (123) 456-7890 ") == "1234567890"
    assert normalize_phone("12345") is None
    assert normalize_phone("") is None
    assert parse_amount("$1,200.50") == (1200.50, None)
    assert parse_amount("") == (None, "missing_amount")
    assert parse_amount("abc") == (None, "invalid_amount")
    assert parse_amount("0") == (0.0, "non_positive_amount")
    assert parse_date("16/11/2026") == pd.Timestamp("2026-11-16")
    assert parse_date("16-Nov-2026") == pd.Timestamp("2026-11-16")


def test_deduplication_and_child_remapping():
    leads = lead_frame([
        ["L2", "", "", " A@X.example ", "", "", "", "", "IN", "", "New", "2026-01-02", ""],
        ["L1", "", "", "a@x.example", "", "", "", "", "India", "", "New", "2026-01-01", ""],
        ["L3", "", "", "b@x.example", "", "", "", "", "US", "", "New", "2026-01-01", ""],
    ])
    prepared, invalid, _ = _prepare_leads(leads)
    assert invalid == {}
    assert dict(zip(prepared.lead_id, prepared.canonical_lead_id))["L2"] == "L1"
    child = pd.DataFrame([["A1", "L2", "web_visit", "2026-01-03"], ["A2", "L999", "call", "2026-01-03"]], columns=["activity_id", "lead_id", "activity_type", "activity_date"])
    clean, keep, bad = _child(child, "activities.csv", prepared, invalid, "2026-11-16")
    assert clean.loc[0, "canonical_lead_id"] == "L1"
    assert keep == [0] and bad[0][1] == ["orphan_lead_reference"]


def test_invalid_parent_and_multiple_reasons():
    leads = lead_frame([["L1", "", "", "", "12345", "", "", "", "", "", "New", "2026-01-01", ""]])
    prepared, invalid, rejects = _prepare_leads(leads)
    child = pd.DataFrame([["O1", "L1", "Closed Won", "0", "bad"]], columns=["opp_id", "lead_id", "stage", "amount", "close_date"])
    _, keep, bad = _child(child, "opportunities.csv", prepared, invalid, "2026-11-16")
    assert not keep
    assert set(bad[0][1]) == {"quarantined_parent", "invalid_date", "non_positive_amount"}
    assert rejects and "missing_email" in rejects[0]["reason_code"]


def test_scoring_caps_future_and_exact_duplicates(tmp_path):
    # Exact duplicate activities remain in the clean table but are removed from scoring.
    result = run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(result["db_path"])
    assert c.execute("select count(*) from activities_clean").fetchone()[0] == 952
    duplicate_rows = c.execute("select sum(row_count) from (select count(*) as row_count from activities_clean group by activity_id having count(*) > 1)").fetchone()[0]
    assert duplicate_rows == 12
    assert c.execute("select count(*) from activities_clean where future_activity_date=1").fetchone()[0] == 4
    assert c.execute("select max(web_visit_points),max(email_open_points) from lead_scores").fetchone() <= (5, 3)


def test_lifecycle_precedence_and_routing(tmp_path):
    result = run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(result["db_path"])
    assert c.execute("select count(*) from lead_classifications where lifecycle_stage='Customer'").fetchone()[0] == 62
    assert c.execute("select count(*) from lead_classifications").fetchone()[0] == c.execute("select count(*) from leads_clean").fetchone()[0]
    assert c.execute("select count(*) from lead_classifications where team='Service' and priority='P1'").fetchone()[0] == 7


def test_renewal_clv_and_ticket_rules(tmp_path):
    result = run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(result["db_path"])
    # CLV is all retained orders, while renewal is only the inclusive 90-day window.
    assert c.execute("select round(clv,2) from lead_classifications where lead_id='L0001'").fetchone()[0] == 5000.0
    assert c.execute("select count(*) from lead_classifications where renewal_eligible=1").fetchone()[0] == 12
    assert c.execute("select count(*) from tickets_clean where status_normalized='escalated'").fetchone()[0] > 0


def test_idempotent_scoped_refresh_and_historical_runs(tmp_path):
    db = tmp_path / "x.sqlite"; out = tmp_path / "out"
    first = run_pipeline("data/raw", db, out, "2026-11-16", "v1")
    second = run_pipeline("data/raw", db, out, "2026-11-16", "v1")
    third = run_pipeline("data/raw", db, out, "2026-11-15", "v1")
    fourth = run_pipeline("data/raw", db, out, "2026-11-16", "v2")
    c = sqlite3.connect(db)
    assert c.execute("select count(*) from lead_classifications").fetchone()[0] == 720
    assert c.execute("select count(*) from pipeline_row_counts").fetchone()[0] == 104
    assert c.execute("select count(distinct run_id) from pipeline_row_counts").fetchone()[0] == 4
    assert c.execute("select count(*) from pipeline_runs where status='successful'").fetchone()[0] == 4
    assert first["run_id"] != second["run_id"] != third["run_id"] != fourth["run_id"]
    assert (out / "2026-11-16_v2").is_dir()


def test_constraints_and_foreign_keys(tmp_path):
    result = run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(result["db_path"])
    c.execute("pragma foreign_keys=on")
    for table in ["leads_clean", "activities_clean", "opportunities_clean", "orders_clean", "tickets_clean", "lead_scores", "lead_classifications", "work_queue", "rejects", "pipeline_row_counts"]:
        primary_key_columns = [row[1] for row in sorted((row for row in c.execute(f"pragma table_info({table})") if row[5]), key=lambda row: row[5])]
        assert primary_key_columns
        assert c.execute(f"pragma foreign_key_list({table})").fetchall()
    with pytest.raises(sqlite3.IntegrityError):
        c.execute("insert into lead_identity_map values ('bad','bad',0,'missing-run','2026-11-16','v1')")
    assert c.execute("pragma foreign_key_check").fetchall() == []


def test_csv_outputs_match_database(tmp_path):
    result = run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(result["db_path"])
    output_dir = Path(result["output_dir"])
    for team, filename in {
        "Inside Sales": "inside_sales.csv",
        "Enterprise Sales": "enterprise_sales.csv",
        "Customer Success / Onboarding": "customer_success_onboarding.csv",
        "Service": "service.csv",
        "Renewals": "renewals.csv",
        "Win-back": "win_back.csv",
        "Account Management": "account_management.csv",
        "Marketing Nurture": "marketing_nurture.csv",
        "Reactivation": "reactivation.csv",
    }.items():
        csv_count = len(pd.read_csv(output_dir / filename))
        db_count = c.execute("select count(*) from work_queue where team=?", (team,)).fetchone()[0]
        assert csv_count == db_count
    assert len(pd.read_csv(output_dir / "rejects.csv")) == c.execute("select count(*) from rejects").fetchone()[0]


def test_csv_publication_failure_is_not_successful(tmp_path, monkeypatch):
    import crm_etl.pipeline as p

    def fail_publication(scope, staging_scope):
        raise IOError("forced publication failure")

    monkeypatch.setattr(p, "_publish_outputs", fail_publication)
    db = tmp_path / "x.sqlite"
    output_dir = tmp_path / "out"
    with pytest.raises(IOError, match="forced publication failure"):
        run_pipeline("data/raw", db, output_dir)
    c = sqlite3.connect(db)
    assert c.execute("select status from pipeline_runs").fetchone()[0] == "failed"
    assert not list(output_dir.glob("2026-11-16_v1/*.csv"))
    assert not list(output_dir.glob(".*.staging/*.csv"))


def test_csv_publication_failure_restores_existing_output(tmp_path, monkeypatch):
    import crm_etl.pipeline as p

    db = tmp_path / "x.sqlite"
    output_dir = tmp_path / "out"
    first_result = run_pipeline("data/raw", db, output_dir)
    final_output = Path(first_result["output_dir"])
    original_file_contents = (final_output / "rejects.csv").read_bytes()
    original_replace = p.os.replace
    replace_calls = {"count": 0}

    def fail_after_backup(source, destination):
        replace_calls["count"] += 1
        if replace_calls["count"] == 2:
            raise IOError("forced failure after backup")
        return original_replace(source, destination)

    monkeypatch.setattr(p.os, "replace", fail_after_backup)
    with pytest.raises(IOError, match="forced failure after backup"):
        run_pipeline("data/raw", db, output_dir)

    c = sqlite3.connect(db)
    statuses = c.execute("select status from pipeline_runs order by started_at").fetchall()
    assert statuses == [("successful",), ("failed",)]
    assert (final_output / "rejects.csv").read_bytes() == original_file_contents
    assert not list(output_dir.glob(".*.staging"))
    assert not list(output_dir.glob(".*.backup"))


def test_failed_run_is_recorded_without_partial_tables(tmp_path, monkeypatch):
    import crm_etl.pipeline as p
    original = p._write_df
    def fail_once(*args):
        raise RuntimeError("forced test failure")
    monkeypatch.setattr(p, "_write_df", fail_once)
    with pytest.raises(RuntimeError, match="forced test failure"):
        run_pipeline("data/raw", tmp_path / "x.sqlite", tmp_path / "out")
    c = sqlite3.connect(tmp_path / "x.sqlite")
    assert c.execute("select status from pipeline_runs").fetchone()[0] == "failed"
    assert not list((tmp_path / "out").glob("**/*.csv"))
    monkeypatch.setattr(p, "_write_df", original)
