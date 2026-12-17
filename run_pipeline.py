import argparse
from crm_etl import run_pipeline

parser = argparse.ArgumentParser()
parser.add_argument("--raw-dir", default="data/raw")
parser.add_argument("--db", default="data/warehouse/crm.sqlite")
parser.add_argument("--output-dir", default="data/output")
parser.add_argument("--business-date", default="2026-11-16")
parser.add_argument("--rule-version", default="v1")
args = parser.parse_args()
print(run_pipeline(args.raw_dir, args.db, args.output_dir, args.business_date, args.rule_version))
