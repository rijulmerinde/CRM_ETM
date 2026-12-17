"""Run the five Part C SQL analytics against a successful warehouse run."""
from __future__ import annotations

import argparse
import csv
import sqlite3
from pathlib import Path


QUERY_FILES = {
    "leads_per_lifecycle_stage": "leads_per_lifecycle_stage.sql",
    "workload_by_team_priority": "workload_by_team_priority.sql",
    "customer_clv_in_renewal_window": "customer_clv_in_renewal_window.sql",
    "sql_or_better_share_by_source": "sql_or_better_share_by_source.sql",
    "high_severity_open_tickets_by_clv": "high_severity_open_tickets_by_clv.sql",
}


def _select_run(connection, requested_run_id):
    if requested_run_id:
        row = connection.execute(
            "SELECT run_id, business_date, rule_version, status "
            "FROM pipeline_runs WHERE run_id = ?",
            (requested_run_id,),
        ).fetchone()
    else:
        row = connection.execute(
            "SELECT run_id, business_date, rule_version, status "
            "FROM pipeline_runs WHERE status = 'successful' "
            "ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
    if row is None:
        raise ValueError("No matching pipeline run was found")
    if row[3] != "successful":
        raise ValueError(f"Pipeline run {row[0]} is not successful")
    return {"run_id": row[0], "business_date": row[1], "rule_version": row[2]}


def run_analytics(
    db_path="data/warehouse/crm.sqlite",
    output_dir="data/output",
    sql_dir="sql",
    run_id=None,
):
    database_path = Path(db_path)
    base_output_dir = Path(output_dir)
    query_directory = Path(sql_dir)

    connection = sqlite3.connect(f"file:{database_path.as_posix()}?mode=ro", uri=True)
    try:
        selected_run = _select_run(connection, run_id)
        analytics_directory = (
            base_output_dir
            / f"{selected_run['business_date']}_{selected_run['rule_version']}"
            / "analytics"
        )
        analytics_directory.mkdir(parents=True, exist_ok=True)
        results = {}

        for result_name, query_filename in QUERY_FILES.items():
            query_text = (query_directory / query_filename).read_text(encoding="utf-8")
            cursor = connection.execute(query_text, selected_run)
            column_names = [description[0] for description in cursor.description]
            rows = cursor.fetchall()
            output_path = analytics_directory / f"{result_name}.csv"
            with output_path.open("w", newline="", encoding="utf-8") as output_file:
                writer = csv.writer(output_file)
                writer.writerow(column_names)
                writer.writerows(rows)
            results[result_name] = {"path": str(output_path), "row_count": len(rows)}
        return {"run": selected_run, "results": results}
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="data/warehouse/crm.sqlite")
    parser.add_argument("--output-dir", default="data/output")
    parser.add_argument("--sql-dir", default="sql")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    print(run_analytics(args.db, args.output_dir, args.sql_dir, args.run_id))


if __name__ == "__main__":
    main()
