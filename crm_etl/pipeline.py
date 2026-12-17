"""Part B CRM lifecycle ETL pipeline."""
from __future__ import annotations

import json
import re
import sqlite3
import uuid
from pathlib import Path
from datetime import date, datetime, timedelta, timezone
import os
import shutil

import pandas as pd

TEAM_FILES = {
    "Inside Sales": "inside_sales.csv", "Enterprise Sales": "enterprise_sales.csv",
    "Customer Success / Onboarding": "customer_success_onboarding.csv", "Service": "service.csv",
    "Renewals": "renewals.csv", "Win-back": "win_back.csv", "Account Management": "account_management.csv",
    "Marketing Nurture": "marketing_nurture.csv", "Reactivation": "reactivation.csv",
}
REQUIRED = {
    "leads.csv": {"lead_id", "email", "created_date", "lead_status"},
    "activities.csv": {"activity_id", "lead_id", "activity_type", "activity_date"},
    "opportunities.csv": {"opp_id", "lead_id", "stage", "amount", "close_date"},
    "orders.csv": {"order_id", "lead_id", "order_date", "amount", "contract_end_date"},
    "tickets.csv": {"ticket_id", "lead_id", "opened_date", "status", "severity"},
}
CHILD_IDS = {"activities.csv": "activity_id", "opportunities.csv": "opp_id", "orders.csv": "order_id", "tickets.csv": "ticket_id"}
REASON_ORDER = ["orphan_lead_reference", "quarantined_parent", "missing_email", "invalid_email", "invalid_date", "missing_amount", "invalid_amount", "non_positive_amount", "invalid_category"]

def _clean(x):
    return "" if pd.isna(x) else str(x).strip()

def parse_date(value):
    s = _clean(value)
    if not s: return pd.NaT
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y", "%d-%B-%Y"):
        try: return pd.Timestamp(datetime.strptime(s, fmt).date())
        except ValueError: pass
    return pd.NaT

def normalize_email(value): return _clean(value).lower()
def valid_email(value): return bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", value))

def normalize_phone(value):
    s = _clean(value)
    if not s: return None
    plus = "+" if s.startswith("+") else ""
    digits = re.sub(r"\D", "", s)
    return (plus + digits) if len(digits) >= 7 else None

def parse_amount(value):
    s = _clean(value)
    if not s: return None, "missing_amount"
    try: n = float(s.replace("$", "").replace(",", ""))
    except ValueError: return None, "invalid_amount"
    if n <= 0: return round(n, 2), "non_positive_amount"
    return round(n, 2), None

def norm(value): return _clean(value).lower().replace(" ", "_")
def _json(row): return json.dumps({k: (None if pd.isna(v) else str(v)) for k, v in row.items()}, sort_keys=True)

def _utc_iso_timestamp():
    # Keep the existing timezone-naive ISO text format in SQLite while obtaining
    # the timestamp from an explicitly timezone-aware UTC datetime.
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()

ACTIVITY_SOURCE_COLUMNS = ["activity_id", "lead_id", "activity_type", "activity_date"]
WAREHOUSE_TABLES = ["lead_identity_map", "leads_clean", "activities_clean", "opportunities_clean", "orders_clean", "tickets_clean", "lead_scores", "lead_classifications", "work_queue", "rejects", "pipeline_row_counts"]

TABLE_SQL = {
    "lead_identity_map": """CREATE TABLE lead_identity_map (
        lead_id TEXT NOT NULL, canonical_lead_id TEXT NOT NULL, is_duplicate INTEGER NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, lead_id),
        FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id)
    )""",
    "leads_clean": """CREATE TABLE leads_clean (
        lead_id TEXT NOT NULL, first_name TEXT, last_name TEXT, email TEXT, phone TEXT, company TEXT,
        company_size TEXT, industry TEXT, country TEXT, source TEXT, lead_status TEXT, created_date TEXT,
        owner TEXT, email_normalized TEXT NOT NULL, created_date_parsed TEXT NOT NULL, phone_normalized TEXT,
        status_normalized TEXT, country_normalized TEXT, phone_quality_flag TEXT, canonical_lead_id TEXT NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, canonical_lead_id),
        FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        UNIQUE (run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "activities_clean": """CREATE TABLE activities_clean (
        activity_id TEXT NOT NULL, lead_id TEXT NOT NULL, activity_type TEXT, activity_date TEXT,
        lead_id_original TEXT NOT NULL, canonical_lead_id TEXT NOT NULL, resolved INTEGER NOT NULL,
        activity_date_parsed TEXT NOT NULL, activity_type_normalized TEXT NOT NULL,
        child_before_lead_created_date INTEGER NOT NULL, future_activity_date INTEGER NOT NULL,
        source_row_number INTEGER NOT NULL, activity_record_key TEXT NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, activity_record_key),
        FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, canonical_lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id),
        UNIQUE (run_id, business_date, rule_version, activity_record_key)
    )""",
    "opportunities_clean": """CREATE TABLE opportunities_clean (
        opp_id TEXT NOT NULL, lead_id TEXT NOT NULL, stage TEXT, amount TEXT, close_date TEXT,
        lead_id_original TEXT NOT NULL, canonical_lead_id TEXT NOT NULL, resolved INTEGER NOT NULL,
        close_date_parsed TEXT NOT NULL, stage_normalized TEXT NOT NULL, amount_normalized REAL NOT NULL,
        amount_error TEXT, child_before_lead_created_date INTEGER NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, opp_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, canonical_lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "orders_clean": """CREATE TABLE orders_clean (
        order_id TEXT NOT NULL, lead_id TEXT NOT NULL, order_date TEXT, amount TEXT, contract_end_date TEXT,
        lead_id_original TEXT NOT NULL, canonical_lead_id TEXT NOT NULL, resolved INTEGER NOT NULL,
        order_date_parsed TEXT NOT NULL, contract_end_date_parsed TEXT NOT NULL, amount_normalized REAL NOT NULL,
        amount_error TEXT, child_before_lead_created_date INTEGER NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, order_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, canonical_lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "tickets_clean": """CREATE TABLE tickets_clean (
        ticket_id TEXT NOT NULL, lead_id TEXT NOT NULL, opened_date TEXT, status TEXT, severity TEXT,
        lead_id_original TEXT NOT NULL, canonical_lead_id TEXT NOT NULL, resolved INTEGER NOT NULL,
        opened_date_parsed TEXT NOT NULL, status_normalized TEXT NOT NULL, severity_normalized TEXT,
        child_before_lead_created_date INTEGER NOT NULL,
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, ticket_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, canonical_lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "lead_scores": """CREATE TABLE lead_scores (
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL, lead_id TEXT NOT NULL,
        web_visit_points INTEGER NOT NULL, email_open_points INTEGER NOT NULL, form_submit_points INTEGER NOT NULL,
        call_points INTEGER NOT NULL, engagement_score INTEGER NOT NULL, direct_sql_trigger INTEGER NOT NULL,
        active_opportunity INTEGER NOT NULL, customer INTEGER NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, lead_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "lead_classifications": """CREATE TABLE lead_classifications (
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL, lead_id TEXT NOT NULL,
        lifecycle_stage TEXT NOT NULL, team TEXT NOT NULL, priority TEXT NOT NULL,
        classification_reason TEXT NOT NULL, routing_reason TEXT NOT NULL, clv REAL NOT NULL,
        renewal_eligible INTEGER NOT NULL, high_severity_open_ticket INTEGER NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, lead_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, lead_id)
            REFERENCES leads_clean(run_id, business_date, rule_version, canonical_lead_id)
    )""",
    "work_queue": """CREATE TABLE work_queue (
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL, lead_id TEXT NOT NULL,
        lifecycle_stage TEXT NOT NULL, team TEXT NOT NULL, priority TEXT NOT NULL,
        classification_reason TEXT NOT NULL, routing_reason TEXT NOT NULL, clv REAL NOT NULL,
        renewal_eligible INTEGER NOT NULL, high_severity_open_ticket INTEGER NOT NULL, suppression_only INTEGER NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, lead_id), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id),
        FOREIGN KEY (run_id, business_date, rule_version, lead_id)
            REFERENCES lead_classifications(run_id, business_date, rule_version, lead_id)
    )""",
    "rejects": """CREATE TABLE rejects (
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL, source_file TEXT NOT NULL,
        source_record_id TEXT NOT NULL, entity_id TEXT NOT NULL, reason_code TEXT NOT NULL, original_row TEXT NOT NULL,
        PRIMARY KEY (run_id, business_date, rule_version, source_file, source_record_id),
        FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id)
    )""",
    "pipeline_row_counts": """CREATE TABLE pipeline_row_counts (
        run_id TEXT NOT NULL, business_date TEXT NOT NULL, rule_version TEXT NOT NULL,
        category TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY (run_id, category), FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id)
    )""",
}

def _table_has_constraints(conn, table):
    columns = conn.execute(f"PRAGMA table_info({table})").fetchall()
    primary_key = [row[1] for row in sorted((row for row in columns if row[5]), key=lambda row: row[5])]
    foreign_keys = conn.execute(f"PRAGMA foreign_key_list({table})").fetchall()
    required_primary = {
        "lead_identity_map": ["run_id", "business_date", "rule_version", "lead_id"],
        "leads_clean": ["run_id", "business_date", "rule_version", "canonical_lead_id"],
        "activities_clean": ["run_id", "business_date", "rule_version", "activity_record_key"],
        "opportunities_clean": ["run_id", "business_date", "rule_version", "opp_id"],
        "orders_clean": ["run_id", "business_date", "rule_version", "order_id"],
        "tickets_clean": ["run_id", "business_date", "rule_version", "ticket_id"],
        "lead_scores": ["run_id", "business_date", "rule_version", "lead_id"],
        "lead_classifications": ["run_id", "business_date", "rule_version", "lead_id"],
        "work_queue": ["run_id", "business_date", "rule_version", "lead_id"],
        "rejects": ["run_id", "business_date", "rule_version", "source_file", "source_record_id"],
        "pipeline_row_counts": ["run_id", "category"],
    }
    return primary_key == required_primary.get(table, []) and bool(foreign_keys)

def _ensure_warehouse_schema(conn):
    existing = [table for table in WAREHOUSE_TABLES if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()]
    needs_migration = any(not _table_has_constraints(conn, table) for table in existing)
    if not needs_migration:
        for table, sql in TABLE_SQL.items():
            conn.execute(sql.replace(f"CREATE TABLE {table}", f"CREATE TABLE IF NOT EXISTS {table}"))
        return

    saved = {}
    for table in existing:
        saved[table] = pd.read_sql_query(f"SELECT * FROM {table}", conn)
    conn.execute("PRAGMA foreign_keys=OFF")
    for table in reversed(WAREHOUSE_TABLES):
        conn.execute(f"DROP TABLE IF EXISTS {table}")
    for table, sql in TABLE_SQL.items():
        conn.execute(sql)
    for table in WAREHOUSE_TABLES:
        frame = saved.get(table)
        if frame is None or frame.empty:
            continue
        if table == "activities_clean":
            frame["source_row_number"] = range(1, len(frame) + 1)
            frame["activity_record_key"] = frame.apply(lambda row: f"{row.activity_id}:{row.source_row_number}", axis=1)
        columns = [row[1] for row in conn.execute(f"PRAGMA table_info({table})")]
        for column in columns:
            if column not in frame.columns:
                frame[column] = None
        frame[columns].to_sql(table, conn, if_exists="append", index=False)
    conn.commit()
    conn.execute("PRAGMA foreign_keys=ON")

def _publish_outputs(scope, staging_scope):
    backup_scope = scope.parent / f".{scope.name}.backup"
    if backup_scope.exists():
        shutil.rmtree(backup_scope)
    moved_old = False
    try:
        if scope.exists():
            os.replace(scope, backup_scope)
            moved_old = True
        os.replace(staging_scope, scope)
        if moved_old:
            shutil.rmtree(backup_scope)
    except Exception:
        if scope.exists():
            shutil.rmtree(scope)
        if moved_old and backup_scope.exists():
            os.replace(backup_scope, scope)
        raise

def _reasons(reasons):
    reasons = [x for x in reasons if isinstance(x, str) and x]
    return "|".join(sorted(set(reasons), key=lambda x: REASON_ORDER.index(x) if x in REASON_ORDER else len(REASON_ORDER)))

def _reject(run_id, business_date, version, source, row, record_id, entity, reasons):
    return {"run_id": run_id, "business_date": str(business_date), "rule_version": version, "source_file": source,
            "source_record_id": record_id, "entity_id": entity, "reason_code": _reasons(reasons), "original_row": _json(row)}

def _prepare_leads(raw):
    d = raw.copy(); d["email_normalized"] = d.email.map(normalize_email); d["created_date_parsed"] = d.created_date.map(parse_date)
    d["phone_normalized"] = d.phone.map(normalize_phone); d["status_normalized"] = d.lead_status.map(norm); d["country_normalized"] = d.country.map(norm)
    d["phone_quality_flag"] = d.apply(lambda r: "invalid_phone" if _clean(r.phone) and r.phone_normalized is None else None, axis=1)
    invalid = {}; rejects = []
    for _, r in d.iterrows():
        rs = ["missing_email" if not r.email_normalized else "invalid_email" if not valid_email(r.email_normalized) else None]
        rs = [x for x in rs if x]
        if pd.isna(r.created_date_parsed): rs.append("invalid_date")
        if rs: rejects.append(_reject(None, None, None, "leads.csv", r[raw.columns], r.lead_id, r.lead_id, rs)); invalid[r.lead_id] = rs
    valid = d[~d.lead_id.isin(invalid)].copy()
    valid = valid.sort_values(["email_normalized", "created_date_parsed", "lead_id"], na_position="last")
    canonical = valid.groupby("email_normalized", sort=False).first()[["lead_id"]].rename(columns={"lead_id":"canonical_lead_id"}).reset_index()
    d = d.merge(canonical, on="email_normalized", how="left"); d["canonical_lead_id"] = d["canonical_lead_id"].fillna(d.lead_id)
    # Ensure invalid parents map to themselves; valid duplicate rows map to the earliest valid row.
    return d, invalid, rejects

def _child(raw, source, leads, invalid_parents, business_date):
    d = raw.copy(); id_col = CHILD_IDS[source]; d["lead_id_original"] = d.lead_id
    if source == "activities.csv":
        d["source_row_number"] = range(1, len(d) + 1)
        d["activity_record_key"] = d.apply(lambda row: f"{row.activity_id}:{row.source_row_number}", axis=1)
    d["canonical_lead_id"] = d.lead_id.map(leads.set_index("lead_id")["canonical_lead_id"]); d["resolved"] = d.lead_id.isin(set(leads.lead_id))
    if source == "activities.csv":
        d["activity_date_parsed"] = d.activity_date.map(parse_date); d["activity_type_normalized"] = d.activity_type.map(norm)
    elif source == "opportunities.csv":
        d["close_date_parsed"] = d.close_date.map(parse_date); d["stage_normalized"] = d.stage.map(norm)
        d[["amount_normalized", "amount_error"]] = d.apply(lambda r: pd.Series(parse_amount(r.amount)), axis=1)
    elif source == "orders.csv":
        d["order_date_parsed"] = d.order_date.map(parse_date); d["contract_end_date_parsed"] = d.contract_end_date.map(parse_date)
        d[["amount_normalized", "amount_error"]] = d.apply(lambda r: pd.Series(parse_amount(r.amount)), axis=1)
    else:
        d["opened_date_parsed"] = d.opened_date.map(parse_date); d["status_normalized"] = d.status.map(norm); d["severity_normalized"] = d.severity.map(norm)
    rejects=[]; keep=[]; lead_dates=leads.set_index("lead_id")["created_date_parsed"].to_dict()
    for i,r in d.iterrows():
        rs=[]; original_parent=r.lead_id
        if not r.resolved: rs.append("orphan_lead_reference")
        elif original_parent in invalid_parents: rs.append("quarantined_parent")
        date_values = [r[c] for c in r.index if c.endswith("_date_parsed")]
        parsed = date_values[0] if date_values else pd.NaT
        if any(pd.isna(x) for x in date_values): rs.append("invalid_date")
        if source in ("opportunities.csv", "orders.csv") and pd.notna(r.amount_error) and r.amount_error: rs.append(r.amount_error)
        if source == "activities.csv" and r.activity_type_normalized not in {"web_visit","email_open","form_submit","call","meeting","demo_request"}: rs.append("invalid_category")
        if source == "opportunities.csv" and r.stage_normalized not in {"qualification","proposal","negotiation","closed_won","closed_lost"}: rs.append("invalid_category")
        if source == "tickets.csv" and r.status_normalized not in {"open","in_progress","escalated","closed","resolved","pending"}: rs.append("invalid_category")
        if rs: rejects.append((i, rs, original_parent))
        else: keep.append(i)
        if not pd.isna(parsed) and r.resolved and r.lead_id in lead_dates and parsed < lead_dates[r.lead_id]: d.loc[i,"child_before_lead_created_date"] = True
        else: d.loc[i,"child_before_lead_created_date"] = False
        if source == "activities.csv": d.loc[i,"future_activity_date"] = parsed > pd.Timestamp(business_date)
    return d, keep, rejects

def _write_df(conn, name, df):
    df.to_sql(name, conn, if_exists="append", index=False)

def run_pipeline(raw_dir="data/raw", db_path="data/warehouse/crm.sqlite", output_dir="data/output", business_date="2026-11-16", rule_version="v1"):
    raw_dir, db_path, output_dir = Path(raw_dir), Path(db_path), Path(output_dir); output_dir.mkdir(parents=True, exist_ok=True); db_path.parent.mkdir(parents=True, exist_ok=True)
    bd = pd.Timestamp(business_date).date(); run_id = uuid.uuid4().hex; started = _utc_iso_timestamp()
    files={n:pd.read_csv(raw_dir/n,dtype=str,keep_default_na=False) for n in REQUIRED}
    for n, cols in REQUIRED.items():
        missing=cols-set(files[n].columns)
        if missing: raise ValueError(f"{n} missing required columns: {sorted(missing)}")
    conn=sqlite3.connect(db_path); conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("CREATE TABLE IF NOT EXISTS pipeline_runs (run_id TEXT PRIMARY KEY,business_date TEXT,rule_version TEXT,status TEXT,started_at TEXT,ended_at TEXT,error_summary TEXT)")
    conn.commit()
    _ensure_warehouse_schema(conn)
    conn.execute("INSERT INTO pipeline_runs VALUES (?,?,?,?,?,?,?)",(run_id,str(bd),rule_version,"running",started,None,None)); conn.commit()
    database_committed = False
    staging_scope = None
    try:
        leads, invalid, lead_rejects = _prepare_leads(files["leads.csv"])
        lead_rejects=[dict(x,run_id=run_id,business_date=str(bd),rule_version=rule_version) for x in lead_rejects]
        # normalize mapping and clean lead set
        clean=leads[~leads.lead_id.isin(invalid)].drop_duplicates("canonical_lead_id").copy(); clean["run_id"]=run_id; clean["business_date"]=str(bd); clean["rule_version"]=rule_version
        children={}; rejects=list(lead_rejects)
        for source, raw in files.items():
            if source=="leads.csv": continue
            d, keep, bad = _child(raw,source,leads,invalid,bd); children[source]=d.loc[keep].copy()
            for i,rs,parent in bad:
                r=raw.iloc[i]; entity=d.loc[i,"canonical_lead_id"] if pd.notna(d.loc[i,"canonical_lead_id"]) else parent
                rejects.append(_reject(run_id,bd,rule_version,source,r,r[CHILD_IDS[source]],entity,rs))
            children[source]["run_id"]=run_id; children[source]["business_date"]=str(bd); children[source]["rule_version"]=rule_version
        # business metrics
        acts=children["activities.csv"]
        scoring_acts = acts.drop_duplicates(subset=ACTIVITY_SOURCE_COLUMNS, keep="first")
        start=pd.Timestamp(bd)-pd.Timedelta(days=29); inwin=scoring_acts.activity_date_parsed.between(start,pd.Timestamp(bd))
        scored=scoring_acts[inwin & (scoring_acts.future_activity_date == False)]
        opp=children["opportunities.csv"]; orders=children["orders.csv"]; tickets=children["tickets.csv"]
        active=opp[opp.stage_normalized.isin({"qualification","proposal","negotiation"})].groupby("canonical_lead_id").size()
        order_groups=orders.groupby("canonical_lead_id"); clv=order_groups.amount_normalized.sum(); renewal=orders[orders.contract_end_date_parsed.between(pd.Timestamp(bd),pd.Timestamp(bd)+pd.Timedelta(days=90))].groupby("canonical_lead_id").size()
        high=tickets[tickets.status_normalized.isin({"open","in_progress","escalated"}) & tickets.severity_normalized.isin({"high","critical"})].groupby("canonical_lead_id").size()
        scores=[]; classifications=[]
        for _, lead in clean.iterrows():
            lid=lead.canonical_lead_id; a=scored[scored.canonical_lead_id==lid]; web=min(5,(a.activity_type_normalized=="web_visit").sum()); opens=min(3,(a.activity_type_normalized=="email_open").sum()); form=5*(a.activity_type_normalized=="form_submit").sum(); calls=3*(a.activity_type_normalized=="call").sum(); direct=bool((a.activity_type_normalized.isin({"meeting","demo_request"})).any()); score=int(web+opens+form+calls); active_opp=lid in active
            is_customer=lid in clv.index; status=lead.status_normalized
            if is_customer: stage="Customer"; reason=f"Retained order; CLV ${clv[lid]:.2f}"
            elif status=="disqualified": stage="Disqualified"; reason="Source status is Disqualified"
            elif status=="lost": stage="Lost"; reason="Source status is Lost"
            elif direct or (score>=10 and active_opp): stage="SQL"; reason="Direct SQL activity" if direct else "Score >= 10 with active opportunity"
            elif score>=5: stage="MQL"; reason=f"Engagement score {score}"
            else: stage="Lead"; reason=f"Engagement score {score}"
            scores.append(dict(run_id=run_id,business_date=str(bd),rule_version=rule_version,lead_id=lid,web_visit_points=web,email_open_points=opens,form_submit_points=form,call_points=calls,engagement_score=score,direct_sql_trigger=int(direct),active_opportunity=int(active_opp),customer=int(is_customer)))
            high_ticket=lid in high; upcoming=lid in renewal
            if stage=="Customer" and high_ticket: team,priority,rr="Service","P1","High-severity open ticket"
            elif stage=="Customer" and upcoming: team,priority,rr="Renewals","P1",f"Renewal by {orders[orders.canonical_lead_id==lid].contract_end_date_parsed.min().date()}"
            elif stage=="Customer": team,priority,rr="Account Management","P2","Customer account management"
            elif stage=="SQL" and direct: team,priority,rr="Inside Sales","P1","Direct SQL trigger"
            elif stage=="SQL" and active_opp: team,priority,rr="Inside Sales","P1","SQL with active opportunity"
            elif stage=="SQL": team,priority,rr="Inside Sales","P2","SQL engagement score"
            elif stage=="MQL": team,priority,rr="Inside Sales","P2","MQL engagement score"
            elif stage=="Lost": team,priority,rr="Win-back","P2","Lost lifecycle status"
            elif stage=="Disqualified": team,priority,rr="Marketing Nurture","P3","Disqualified suppression holding queue"
            elif pd.Timestamp(lead.created_date_parsed) < start and len(a)==0: team,priority,rr="Reactivation","P2","Inactive since before activity window"
            else: team,priority,rr="Marketing Nurture","P3","Ordinary lead"
            classifications.append(dict(run_id=run_id,business_date=str(bd),rule_version=rule_version,lead_id=lid,lifecycle_stage=stage,team=team,priority=priority,classification_reason=reason,routing_reason=rr,clv=float(clv.get(lid,0)),renewal_eligible=int(upcoming),high_severity_open_ticket=int(high_ticket)))
        scores=pd.DataFrame(scores); classes=pd.DataFrame(classifications); rejects=pd.DataFrame(rejects)
        # Scoped refresh and table loads. Row-count history is intentionally not deleted.
        tables=["work_queue","lead_classifications","lead_scores","activities_clean","opportunities_clean","orders_clean","tickets_clean","leads_clean","lead_identity_map","rejects"]
        # Tables are intentionally retained. Only this business-date/rule-version scope is refreshed.
        for t in tables:
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (t,)).fetchone():
                conn.execute(f"DELETE FROM {t} WHERE business_date=? AND rule_version=?", (str(bd), rule_version))
        mapping=leads[["lead_id","canonical_lead_id"]].copy(); mapping["is_duplicate"]=(mapping.lead_id!=mapping.canonical_lead_id).astype(int); mapping["run_id"]=run_id; mapping["business_date"]=str(bd); mapping["rule_version"]=rule_version
        queue=classes.copy(); queue["suppression_only"]=(queue.team=="Marketing Nurture") & (queue.lifecycle_stage=="Disqualified")
        for name,df in [("lead_identity_map",mapping),("leads_clean",clean),("activities_clean",acts),("opportunities_clean",opp),("orders_clean",orders),("tickets_clean",tickets),("lead_scores",scores),("lead_classifications",classes),("work_queue",queue),("rejects",rejects)]: _write_df(conn,name,df)
        counts=[]
        for category,n in [("source_leads",len(files["leads.csv"])),("source_activities",len(files["activities.csv"])),("source_opportunities",len(files["opportunities.csv"])),("source_orders",len(files["orders.csv"])),("source_tickets",len(files["tickets.csv"])),("clean_leads",len(clean)),("clean_activities",len(acts)),("clean_opportunities",len(opp)),("clean_orders",len(orders)),("clean_tickets",len(tickets)),("rejects",len(rejects))]: counts.append((run_id,str(bd),rule_version,category,n))
        counts.append((run_id,str(bd),rule_version,"classifications",len(classes)))
        counts.append((run_id,str(bd),rule_version,"work_queue",len(queue)))
        reject_reason_counts = {}
        for reason_code in rejects.reason_code:
            for reason in str(reason_code).split("|"):
                reject_reason_counts[reason] = reject_reason_counts.get(reason, 0) + 1
        for reason in sorted(reject_reason_counts):
            counts.append((run_id,str(bd),rule_version,f"reject_reason_{reason}",reject_reason_counts[reason]))
        for team in TEAM_FILES:
            team_count = int((queue.team == team).sum())
            counts.append((run_id,str(bd),rule_version,f"queue_team_{team}",team_count))
        pd.DataFrame(counts,columns=["run_id","business_date","rule_version","category","count"]).to_sql("pipeline_row_counts",conn,index=False,if_exists="append")
        if len(classes)!=len(clean) or classes.lead_id.nunique()!=len(clean): raise ValueError("classification uniqueness check failed")
        scope=output_dir/f"{bd}_{rule_version}"
        staging_scope=output_dir/f".{scope.name}.{run_id}.staging"
        if staging_scope.exists():
            shutil.rmtree(staging_scope)
        staging_scope.mkdir(parents=True)
        rejects.to_csv(staging_scope/"rejects.csv",index=False)
        # Write every required CSV to staging before committing the database rows.
        for team,fn in TEAM_FILES.items():
            classes[classes.team==team].to_csv(staging_scope/fn,index=False)
        expected_output_files = {"rejects.csv", *TEAM_FILES.values()}
        if {path.name for path in staging_scope.glob("*.csv")} != expected_output_files:
            raise IOError("staged output files are incomplete")
        conn.execute("UPDATE pipeline_runs SET status='publishing' WHERE run_id=?",(run_id,)); conn.commit()
        database_committed = True
        _publish_outputs(scope, staging_scope)
        conn.execute("UPDATE pipeline_runs SET status='successful',ended_at=? WHERE run_id=?",(_utc_iso_timestamp(),run_id)); conn.commit()
        conn.close()
        return {"run_id":run_id,"counts":dict((x[3],x[4]) for x in counts),"db_path":str(db_path),"output_dir":str(scope)}
    except Exception as exc:
        if staging_scope is not None and staging_scope.exists():
            shutil.rmtree(staging_scope)
        if not database_committed:
            conn.rollback()
        conn.execute("UPDATE pipeline_runs SET status='failed',ended_at=?,error_summary=? WHERE run_id=?",(_utc_iso_timestamp(),str(exc),run_id)); conn.commit(); conn.close(); raise

