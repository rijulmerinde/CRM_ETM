# CRM Lifecycle ETL Pipeline

This project extracts and validates five CRM CSV files, normalizes and deduplicates lead data, calculates lifecycle signals, and writes lifecycle classifications and team work queues. Clean entities, rejects, run metadata, scores, and classifications are stored in SQLite.

## Prerequisites

- Python 3.13.3 (the tested environment)
- The five input files in `data/raw/`:
  `leads.csv`, `activities.csv`, `opportunities.csv`, `orders.csv`, and `tickets.csv`

Create an optional virtual environment, then install the runtime and test dependencies:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Run the pipeline

From the project root:

```powershell
python run_pipeline.py
```

The defaults are business date `2026-11-16` and lifecycle rule version `v1`. Both can be changed, along with the input and output locations:

```powershell
python run_pipeline.py --business-date 2026-11-15 --rule-version v1 --raw-dir data/raw --db data/warehouse/crm.sqlite --output-dir data/output
```

Each business-date/rule-version run is refreshed independently. The SQLite database is written to `data/warehouse/crm.sqlite`. CSV queues and `rejects.csv` are written under `data/output/<business-date>_<rule-version>/`.

## Run tests

```powershell
pytest -q
```

Tests use the supplied raw data for integration checks and temporary directories for isolated database/output checks.
