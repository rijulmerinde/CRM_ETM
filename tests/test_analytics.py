import csv
import sqlite3
from pathlib import Path

from analytics_runner import run_analytics
from crm_etl.pipeline import run_pipeline


def test_consolidated_sql_contains_each_individual_query():
    sql_directory = Path("sql")
    consolidated_sql = (sql_directory / "analytics.sql").read_text(encoding="utf-8")
    individual_files = [
        "leads_per_lifecycle_stage.sql",
        "workload_by_team_priority.sql",
        "customer_clv_in_renewal_window.sql",
        "sql_or_better_share_by_source.sql",
        "high_severity_open_tickets_by_clv.sql",
    ]

    expected_headings = [
        "-- 1. Leads per lifecycle stage:",
        "-- 2. Workload by team and priority:",
        "-- 3. Customer CLV in the renewal window:",
        "-- 4. SQL-or-better share by source:",
        "-- 5. High-severity open tickets by CLV:",
    ]
    for heading, filename in zip(expected_headings, individual_files):
        individual_sql = (sql_directory / filename).read_text(encoding="utf-8").strip()
        assert heading in consolidated_sql
        assert individual_sql in consolidated_sql


def test_analytics_runner_exports_all_queries(tmp_path):
    database_path = tmp_path / "analytics.sqlite"
    output_root = tmp_path / "outputs"
    run_pipeline("data/raw", database_path, output_root)

    result = run_analytics(database_path, output_root)
    analytics_directory = output_root / "2026-11-16_v1" / "analytics"

    assert result["run"]["rule_version"] == "v1"
    assert result["results"]["leads_per_lifecycle_stage"]["row_count"] == 6
    assert result["results"]["workload_by_team_priority"]["row_count"] == 27
    assert result["results"]["customer_clv_in_renewal_window"]["row_count"] == 12
    assert result["results"]["sql_or_better_share_by_source"]["row_count"] == 7
    assert result["results"]["high_severity_open_tickets_by_clv"]["row_count"] == 7
    assert len(list(analytics_directory.glob("*.csv"))) == 5


def test_analytics_results_reconcile_with_warehouse(tmp_path):
    database_path = tmp_path / "analytics.sqlite"
    output_root = tmp_path / "outputs"
    run_pipeline("data/raw", database_path, output_root)
    run_analytics(database_path, output_root)
    analytics_directory = output_root / "2026-11-16_v1" / "analytics"

    connection = sqlite3.connect(database_path)
    lifecycle_total = connection.execute(
        "select count(*) from lead_classifications"
    ).fetchone()[0]
    workload_total = connection.execute(
        "select count(*) from work_queue"
    ).fetchone()[0]

    with (analytics_directory / "leads_per_lifecycle_stage.csv").open(newline="", encoding="utf-8") as source:
        lifecycle_rows = list(csv.DictReader(source))
    with (analytics_directory / "workload_by_team_priority.csv").open(newline="", encoding="utf-8") as source:
        workload_rows = list(csv.DictReader(source))

    assert sum(int(row["lead_count"]) for row in lifecycle_rows) == lifecycle_total
    assert sum(int(row["assigned_lead_count"]) for row in workload_rows) == workload_total
    assert len(workload_rows) == 27


def test_ticket_analytics_is_ranked_with_canonical_tie_breaker(tmp_path):
    database_path = tmp_path / "analytics.sqlite"
    output_root = tmp_path / "outputs"
    run_pipeline("data/raw", database_path, output_root)
    run_analytics(database_path, output_root)
    ticket_file = output_root / "2026-11-16_v1" / "analytics" / "high_severity_open_tickets_by_clv.csv"

    with ticket_file.open(newline="", encoding="utf-8") as source:
        rows = list(csv.DictReader(source))

    assert [int(row["clv_rank"]) for row in rows] == list(range(1, len(rows) + 1))
    for previous, current in zip(rows, rows[1:]):
        previous_value = float(previous["customer_lifetime_value"])
        current_value = float(current["customer_lifetime_value"])
        assert previous_value >= current_value
        if previous_value == current_value:
            assert previous["canonical_lead_id"] < current["canonical_lead_id"]
