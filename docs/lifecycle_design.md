# CRM Lifecycle ETL design

## 1. Purpose and scope

This design turns the five CRM extracts into cleaned relational data, one lifecycle classification per clean canonical lead, and operational work queues. The v1 pipeline is deliberately small enough to implement, test, and explain within the assignment's 4–6 hour timebox.

The fixed example business date is `2026-11-16`, but the pipeline receives the business date as a parameter. The lifecycle rule version is explicit and begins at `v1`.

The original assignment data remains outside the solution repository. The pipeline receives a configurable raw-data directory containing:

- `leads.csv`
- `activities.csv`
- `opportunities.csv`
- `orders.csv`
- `tickets.csv`

## 2. End-to-end execution sequence

1. Extract all five CSV files as text, preserving source column names and source values.
2. Validate required schemas and record source row counts. If file reading or schema validation fails, stop before creating a run record.
3. Create the run identity from the requested business date and rule version, and open the scoped SQLite transaction.
4. Parse dates, normalize emails, phones, statuses, countries, activity types, opportunity stages, ticket fields, and amounts without overwriting original values.
5. Validate leads, identify canonical leads, and write the original-to-canonical lead mapping.
6. Resolve every child record to its canonical parent before applying child-level validation.
7. Quarantine invalid parents, orphan children, children of quarantined parents, and invalid child rows. Preserve all applicable reasons in the rejects output.
8. Load cleaned leads and retained child records into run-scoped warehouse tables.
9. Calculate the activity score and qualification signals for each clean canonical lead.
10. Classify each clean lead into exactly one lifecycle stage.
11. Route each classified lead to exactly one team with one priority and one readable reason.
12. Load classifications and operational queue rows, write one queue file per listed team category (empty where no v1 condition is active), and write the rejects file.
13. Run the pipeline's row-count, uniqueness, referential-integrity, and staged-output checks before committing the database changes. If validation fails, roll back the scoped refresh and record the failed run.
14. Commit the database changes with the run status `publishing`, publish the staged CSV directory, and mark the run `successful` only after publication succeeds. If publication fails, mark the run `failed` and restore the previous output directory where applicable; the already-committed database changes are not rolled back. SQL analytics and the automated Pytest suite are separate post-run verification commands.

## 3. Extraction and normalization

All source columns are initially read as text. Normalized columns are added alongside the original values so that audit and reject outputs retain the delivered data.

Normalization includes:

- Trim email values and lowercase them for identity matching.
- Parse the three observed date formats: `YYYY-MM-DD`, `DD/MM/YYYY`, and `DD-Mon-YYYY`.
- Normalize status, severity, stage, country, and activity values by trimming and applying the approved case normalization.
- Normalize phones by retaining digits and an optional leading `+`; invalid non-empty phones become null with an `invalid_phone` flag.
- Normalize USD amount strings by trimming, removing `$` and commas, and parsing to numeric values with two decimal places.
- Preserve country aliases in the source value while recording a normalized country value for analysis.

Required identifiers and dates that cannot be parsed are invalid records. Future activity dates are retained and flagged; they are excluded from the scoring window rather than quarantined. Child dates before lead creation are retained and flagged, as approved.

## 4. Lead identity and parent-child handling

Leads are processed before children.

1. A lead with missing or syntactically invalid email is quarantined as `missing_email` or `invalid_email`.
2. Valid normalized emails identify duplicate lead records.
3. The canonical duplicate is the earliest `created_date`; ties use the lexicographically smallest `lead_id`.
4. The mapping from every original lead ID to its canonical lead ID is retained.
5. Child records are resolved through this mapping before child validation, so duplicate leads cannot split activity, opportunity, order, or ticket history.
6. A child whose `lead_id` is absent from the original leads extract is quarantined as `orphan_lead_reference`.
7. A child whose parent exists in the original extract but is quarantined for email is quarantined as `quarantined_parent`.
8. Independent child validation is then applied. A record may have multiple reasons, but it never creates multiple cleaned copies.

Children of quarantined parents and orphan children remain available in rejects for audit. They do not contribute to scoring, lifecycle classification, CLV, renewal, ticket prioritization, or queues.

## 5. Quarantine and rejects

The rejects structure is consistent across all five source files:

| Column | Meaning |
|---|---|
| `run_id` | Identifier for this execution |
| `business_date` | Supplied business date |
| `rule_version` | Lifecycle rule version, such as `v1` |
| `source_file` | Source CSV name |
| `source_record_id` | Original entity ID from the source file |
| `entity_id` | Canonical lead ID where resolvable, otherwise the source lead or record ID |
| `reason_code` | All applicable reasons, pipe-delimited in deterministic order |
| `original_row` | Complete original source row serialized as JSON text |

The pipeline writes one rejects row per source record, even when multiple reasons apply. Examples include `missing_email`, `quarantined_parent|invalid_date`, `invalid_amount`, `non_positive_amount`, and `orphan_lead_reference`. No source record is silently dropped.

Invalid phone values do not quarantine a lead. Invalid or non-positive required opportunity and order amounts do quarantine those child records. Invalid required dates and unsupported required categorical values quarantine the affected child record. Future activities and child-before-lead dates are flags, not rejection reasons by themselves.

## 6. Activity scoring and lifecycle classification

The inclusive activity window is `2026-10-18` through `2026-11-16`. Exact duplicate activity records are removed before scoring. Activities after the business date are retained for audit but excluded from this run's score and historical engagement metrics.

Scoring uses the approved rules:

| Activity | Rule |
|---|---|
| `web_visit` | 1 point, capped at 5 per lead |
| `email_open` | 1 point, capped at 3 per lead |
| `form_submit` | 5 points per valid record |
| `call` | 3 points per valid record |
| `meeting` | Direct SQL trigger |
| `demo_request` | Direct SQL trigger |

Lifecycle classification is evaluated in this order:

1. **Customer:** at least one valid retained order.
2. **Disqualified:** normalized source status is `disqualified`.
3. **Lost:** normalized source status is `lost`.
4. **SQL:** a direct SQL trigger, or score at least 10 with an active opportunity in Qualification, Proposal, or Negotiation.
5. **MQL:** score from 5 through 9 without a direct SQL trigger.
6. **Lead:** all other clean leads.

Customers therefore override source statuses and engagement signals. Disqualified and Lost override SQL and MQL. Each classification stores the rule version, score, evidence flags, and human-readable classification reason.

## 7. Customer value, renewal, and ticket signals

Customer lifetime value is the sum of all valid retained order amounts for the canonical lead, including orders outside the renewal window.

The approved renewal window is inclusive from `2026-11-16` through `2027-02-14`. Expired contracts are excluded from renewal eligibility but their valid order value remains part of CLV.

Ticket statuses are normalized as follows:

- Open: `Open`, `In Progress`, `Escalated`
- Closed: `Closed`, `Resolved`
- Not open in v1: `Pending`

High severity is `High` or `Critical`. Only valid retained tickets linked to canonical customers are used. Customers with qualifying tickets are ranked by total CLV, descending, with canonical `lead_id` as the ascending tie-breaker.

## 8. Team routing and priorities

Classification and routing are separate. Routing is evaluated in this order:

| Condition | Team | Priority |
|---|---|---|
| Customer with high-severity open ticket | Service | P1 |
| Customer with upcoming renewal and no high-severity open ticket | Renewals | P1 |
| Other customer | Account Management | P2 |
| SQL with direct SQL trigger | Inside Sales | P1 |
| SQL with active opportunity | Inside Sales | P1 |
| Other SQL | Inside Sales | P2 |
| MQL | Inside Sales | P2 |
| Eligible inactive lead | Reactivation | P2 |
| Lost | Win-back | P2 |
| Disqualified | Marketing Nurture suppression/holding queue | P3 |
| Ordinary Lead | Marketing Nurture | P3 |

Service takes precedence over Renewals. Renewals takes precedence over Account Management. New-business routing defaults to Inside Sales. Enterprise Sales and Customer Success / Onboarding are supported categories but have no active v1 routing condition because the source provides neither an enterprise classification/approved company-size threshold nor an onboarding indicator/approved onboarding window.

The Disqualified queue must not trigger marketing communications or sales outreach. Every clean lead receives exactly one team, one priority, and one readable routing reason containing the relevant evidence.

For v1 inactivity, an eligible inactive lead is a non-customer, non-Lost, non-Disqualified lead created before the activity window and with no valid activity in the activity window. A lead created inside the window with no activity remains an ordinary Lead. This uses the already approved scoring window and introduces no additional inactivity threshold.

## 9. Proposed v1 warehouse structure

SQLite stores the following run-scoped relational tables:

| Table | Purpose |
|---|---|
| `pipeline_runs` | Run ID, business date, rule version, start/end status, timestamps, and error summary |
| `pipeline_row_counts` | Counts by run, source/entity, stage, and reject or queue category |
| `lead_identity_map` | Every original lead ID and its canonical lead ID, including duplicate status |
| `leads_clean` | One canonical clean lead row with normalized fields and quality flags |
| `activities_clean` | Retained activities with canonical lead ID, parsed date, and quality flags |
| `opportunities_clean` | Retained opportunities with canonical lead ID, parsed amount/date, stage, and flags |
| `orders_clean` | Retained orders with canonical lead ID, parsed amount/dates, and renewal flags |
| `tickets_clean` | Retained tickets with canonical lead ID, normalized status/severity, and flags |
| `lead_scores` | One score row per clean canonical lead with component scores and qualification flags |
| `lead_classifications` | One lifecycle, team, priority, and readable reason per clean lead |
| `work_queue` | Operational queue rows, including team and suppression/holding status |
| `rejects` | One row per rejected source record using the standard rejects structure |

Every table is scoped by `run_id`, `business_date`, and `rule_version` where applicable. Source IDs and canonical lead IDs have uniqueness constraints appropriate to their entity and run. The queue table has one row per clean canonical lead for the run.

## 10. Idempotency and historical versioning

The refresh key is the pair `(business_date, rule_version)`. A rerun of that pair replaces only its prior run-scoped warehouse rows and output files, within a transaction. It does not affect outputs for another business date or rule version.

The pipeline records the run ID and rule version on every output. A future approved rule change creates a new version, such as `v2`, and preserves the prior v1 classifications. Historical reclassification is an explicit backfill, not an automatic rewrite of prior results.

Incremental loading, change-data capture, and daily stage snapshots are outside v1.

## 11. Operational outputs and monitoring

The pipeline produces:

- One SQLite warehouse database.
- One queue CSV for each listed team category: Inside Sales, Enterprise Sales, Customer Success / Onboarding, Service, Renewals, Win-back, Account Management, Marketing Nurture, and Reactivation. Enterprise Sales and Customer Success / Onboarding files are valid empty queues in v1 because they have no active routing condition.
- A rejects CSV using the standard structure.
- Run metadata and row-count logs.

Enterprise Sales and Customer Success / Onboarding remain documented team categories with empty v1 queue rows until their approved routing conditions are introduced later.

Monitoring checks include source row counts, retained and rejected counts, reject reason counts, duplicate identifiers, one classification per clean lead, one queue row per clean lead, valid team/priority combinations, and successful SQLite transaction completion. A failed validation prevents publication of a partial run.

## 12. Tests and analytics

Pytest tests cover email and phone cleaning, amount/date parsing, canonical lead selection, parent resolution, orphan and quarantined-parent rejects, duplicate activity handling, scoring boundaries, lifecycle precedence, routing precedence, priority assignment, renewal boundaries, CLV aggregation, and idempotent reruns.

SQL analytics answer the assignment's five questions from the warehouse: lifecycle counts, team/priority workload, renewal-window value, SQL-or-better share by source, and high-severity open-ticket customers ranked by CLV.
