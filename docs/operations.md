# Operations and Quality

This document describes the operational behavior implemented by Part B and Part C. It does not add a scheduler, alerting service, incremental loading, configurable rule tables, or daily snapshots.

## Nightly execution

The repository has no scheduler. An external scheduler would invoke this project-relative command from the repository root once per business day:

```powershell
python run_pipeline.py --business-date 2026-11-16 --rule-version v1 --raw-dir data/raw --db data/warehouse/crm.sqlite --output-dir data/output
```

The scheduler should supply the business date explicitly. The command defaults to `2026-11-16` and `v1` when no overrides are provided.

The five input files are read from `data/raw/`, and their required columns are checked before a run record is created. If file reading or schema checks fail, execution stops with an error and no row is written to `pipeline_runs`. After the run record exists, errors during processing, database updates, or output publication are recorded against that run.

The pipeline writes the warehouse to `data/warehouse/crm.sqlite` and run-scoped queue/reject files to `data/output/<business-date>_<rule-version>/`.

Part C analytics can be run after a successful ETL run:

```powershell
python analytics_runner.py
```

The analytics runner selects the latest successful run unless `--run-id` is supplied. It writes five CSVs to that run's `analytics/` directory.

## Monitoring run health

Run metadata is stored in `pipeline_runs`. Inspect these fields for each execution:

- `run_id`
- `business_date`
- `rule_version`
- `status`
- `started_at`
- `ended_at`
- `error_summary`

The expected terminal status is `successful`. A run may be `running` or `publishing` during execution. Validation, database, or publication errors change it to `failed`.

Row counts are stored in `pipeline_row_counts` and are associated with the originating `run_id`, business date, and rule version. The current categories include:

- Source counts for all five CSV files.
- Clean counts for leads, activities, opportunities, orders, and tickets.
- Aggregate rejects, classifications, and work queue counts.
- Individual reject-reason counts.
- Individual queue/team counts, including zero-count supported teams.

For a successful run, compare the row-count categories with the source files, clean tables, `rejects`, `lead_classifications`, `work_queue`, and queue CSVs. Also check duplicate identifiers and one classification and queue row per clean lead.

SQLite foreign-key integrity can be checked with:

```powershell
python -c "import sqlite3; c=sqlite3.connect('data/warehouse/crm.sqlite'); print(c.execute('pragma foreign_key_check').fetchall())"
```

An empty result is expected. The automated tests also check keys, scoped uniqueness, and database/CSV reconciliation.

## Detecting bad runs

The implementation detects or prevents these conditions:

- Missing required source columns.
- Invalid lead emails and dates.
- Orphan children and children of quarantined parents.
- Invalid child dates, amounts, categories, and required relationships covered by the implemented validation rules.
- Duplicate source identifiers through database constraints and test checks.
- Unexpected classification uniqueness through the pipeline validation check.
- Invalid foreign-key relationships through SQLite constraints.
- Incomplete staged CSV publication before the run can become successful.
- Publication failures after an existing output directory has been moved to backup, with restoration of the previous output directory.

Compare source, clean, reject, classification, queue, and reason/team counts with the source extracts and prior runs. No alerting service is included; an external scheduler or operator must inspect the failed status and error summary.

## Failed runs and reruns

Database writes use SQLite transactions. A failure before commit rolls back the scoped refresh and records a failed run. During output publication, the run is `publishing`, not `successful`; a publication failure records `failed`.

CSV files are first written to a run-specific staging directory. The completed directory is published atomically. When replacing an existing scope, the previous directory is backed up and restored if replacement fails. Staging and backup directories are cleaned up after success or rollback.

To rerun a failed or suspect run, execute the same command with the same business date and rule version after reviewing the error:

```powershell
python run_pipeline.py --business-date 2026-11-16 --rule-version v1
```

The rerun replaces only entity and queue outputs for that date/version scope. It preserves other scopes and row-count history for earlier run IDs.

## Lifecycle rule changes

Lifecycle rules are versioned explicitly. An approved rule change requires a code change, tests, and a new version, such as:

```powershell
python run_pipeline.py --business-date 2026-11-16 --rule-version v2
```

For example, the assignment's possible change from an SQL threshold of 60 to 70 is illustrative. This project does not use a 60/70 threshold; v1 uses the activity-point scale and SQL rules in the approved decisions. If an actual approved change modifies those rules, update the code, test it with `pytest -q`, and run a separate `v2` job. Its output is stored in `2026-11-16_v2`. Existing `v1` results remain unchanged. Reclassifying history requires an explicit backfill under `v2`.

There is no configurable rules table. Rule changes require a reviewed code change and an explicit rule-version value.

## Automated quality checks

Run the complete suite from the repository root:

```powershell
pytest -q
```

The tests cover the implemented cleaning and lifecycle behavior, including:

- Email, phone, date, and amount normalization helpers.
- Canonical lead selection and duplicate child remapping.
- Missing/invalid email parents, orphan references, and combined reject reasons.
- Retention of exact duplicate activities and exclusion from scoring.
- Future activity handling, scoring caps, SQL triggers, and lifecycle classification.
- Customer precedence, renewal/CLV behavior, ticket routing, team priority, and reactivation routing on the supplied data.
- Database primary/foreign-key enforcement and integrity checks.
- Idempotent scoped reruns, historical dates, and a second rule version.
- CSV/database consistency and output publication failure rollback.
- All five SQL analytics, including zero workload combinations, warehouse reconciliation, and ticket ranking tie-breaks.

The tests are not exhaustive and do not test production infrastructure. They do not cover an external scheduler, alert delivery, concurrent executions, filesystem failures beyond the tested publication rollback, database backup/restore, or deployment infrastructure.

## Implemented versus production infrastructure

Implemented in this assignment:

- Parameterized command-line ETL execution.
- SQLite transactions, scoped refresh, run metadata, row counts, constraints, and foreign-key checks.
- Reject preservation and generated team queues.
- Staged CSV publication with rollback handling.
- Explicit lifecycle rule versions and historical scope preservation.
- Pytest quality checks and SQL analytics exports.

Production infrastructure would still be needed for:

- A managed nightly scheduler and process supervision.
- Alert routing, dashboards, and centralized logs.
- Database backups, retention, disaster recovery, and access control.
- Concurrency locking and multi-worker coordination.
- Secrets management, deployment packaging, and environment-specific configuration.
- Operational retry policies and data-source availability monitoring.

Incremental loading, daily lifecycle snapshots, and configurable rule tables are intentionally outside v1.
