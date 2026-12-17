# CRM Lifecycle ETL decisions

## 1. Purpose and scope

This document records the approved business rules, confirmed source-data observations, approved v1 technical choices, and remaining deferred work for the CRM lifecycle ETL assignment.

The pipeline will process the synthetic extracts `leads.csv`, `activities.csv`, `opportunities.csv`, `orders.csv`, and `tickets.csv`. It must clean and validate data, quarantine unusable records with reasons, classify every clean lead into exactly one lifecycle stage and team with a priority and readable reason, load relational warehouse tables, create one work queue per team, be idempotent, and log row counts at each stage.

The fixed business date is **2026-11-16**. The date must be passed to the pipeline rather than read from the system clock. The assignment also requires automated tests, SQL analytics, operational documentation, and sample outputs.

The data is synthetic and must not be uploaded to a public service. The original assignment materials must remain unchanged, and the solution must not contain credentials or tokens.

## 2. Dataset observations

- `leads.csv`: 259 rows, 13 columns.
- `activities.csv`: 963 rows, 4 columns.
- `opportunities.csv`: 99 rows, 5 columns.
- `orders.csv`: 68 rows, 5 columns.
- `tickets.csv`: 82 rows, 5 columns.
- 62 leads have at least one order; 226 leads have at least one valid child record; 33 leads have no valid child record.
- Six duplicate `activity_id` groups cover 12 activity rows. No duplicate `lead_id`, `opp_id`, `order_id`, or `ticket_id` values were observed.
- Five leads have missing emails (`L8000`-`L8004`); four have invalid-looking emails (`L8500`-`L8503`). There are 10 normalized duplicate-email groups covering 20 lead rows.
- 82 phone values are missing. Of the nonblank values, 66 contain fewer than seven digits; `12345` is repeated.
- Lead statuses have casing variants, including `New`, `Working`, `Qualified`, `Converted`, `Lost`, and `Disqualified`. Country values include aliases such as `IN`/`India`, `UK`/`United Kingdom`, and `US`/`USA`/`United States`.
- Dates use `YYYY-MM-DD`, `DD/MM/YYYY`, and `DD-Mon-YYYY` formats.
- Four activities are after 2026-11-16; 23 opportunity close dates are after 2026-11-16; and 46 order contract-end dates are after 2026-11-16.
- Six activities reference missing leads `L7771`-`L7776`; two orders reference `L7771` and `L7772`; and one ticket references `L7773`. No opportunity references a missing lead.
- Child records dated before their associated lead's `created_date` include 64 activities, 33 opportunities, 36 orders, and 20 tickets.

These are source-data observations, not additional business rules.

## 3. Data cleaning and deduplication

### Leads and identity

- Trim email addresses and convert them to lowercase. Records with the same normalized email are duplicate leads.
- Keep the lead with the earliest `created_date` as canonical. If dates tie, keep the lexicographically smallest `lead_id`.
- The canonical lead represents the duplicate group in the cleaned lead dataset.
- Reassign all activities, opportunities, orders, and tickets belonging to duplicate leads to the canonical lead.
- Maintain an explicit mapping from every original duplicate `lead_id` to its canonical `lead_id`, preserving original source identifiers. Child records must not be lost or counted twice.
- A lead must have a non-empty, syntactically valid email to enter the cleaned lead dataset. Quarantine missing emails as `missing_email` and invalid emails as `invalid_email`.
- Do not invent, infer, or repair email addresses. Preserve the original source records unchanged. Children linked to leads quarantined for missing or invalid email are themselves quarantined with reason `quarantined_parent`; their original rows and identifiers are preserved.

Email is the assignment's person-matching identifier. Without a valid email, reliable email-based deduplication and identity resolution are not possible; quarantine preserves the records for audit and review.

### Child records and dates

- A child record is an orphan only when its `lead_id` is absent from the original source `leads.csv`.
- Quarantine orphan activities, opportunities, orders, and tickets with reason `orphan_lead_reference`. Preserve the original record and source identifiers. Do not create synthetic leads or reassign orphans to unrelated leads.
- Resolve duplicate lead IDs to their canonical lead before processing child records. Children linked to a lead that exists in the original source but is quarantined for missing or invalid email are quarantined with reason `quarantined_parent`.
- Apply independent child-level validation after parent resolution. A child can have both a parent-handling reason and one or more child-validation reasons.
- Preserve all applicable reasons for a source record in one rejects record; do not create duplicate cleaned records or silently discard a record.
- Child records require a valid parent relationship. Inventing a parent or assigning an unrelated lead would introduce unsupported customer relationships.
- Retain future-dated activities and flag them `future_activity_date` when they are after 2026-11-16. Preserve their dates, do not quarantine them solely for being future-dated, and exclude them from scoring and historical engagement metrics for this run.
- Retain child records dated before the associated lead's `created_date` and flag them `child_before_lead_created_date`. Do not change either date or quarantine the record solely for this relationship. For activity scoring, use the activity date and scoring window; do not exclude an activity automatically because it predates CRM lead creation.
- Historical interactions and transactions may have been imported after they originally occurred, so this date relationship alone does not establish invalidity.

### Phones and amounts

- Phones are optional. Trim non-empty values and normalize them by retaining digits and an optional leading `+`.
- A phone with fewer than seven digits is invalid. Set the cleaned phone to `NULL`, add `invalid_phone`, and preserve the original value. Do not quarantine a lead solely for a missing or invalid phone. Phones are not identity or deduplication keys.
- This improves consistency without claiming that a number is reachable or genuinely assigned.
- Treat all order and opportunity amounts as USD as an explicit simplifying assumption for this synthetic assignment; do not convert currencies.
- For both order and opportunity amounts, trim whitespace, remove symbols such as `$` and separators such as commas, convert to numeric, and store two decimal places.
- Quarantine missing, nonnumeric, zero, or negative amounts as `missing_amount`, `invalid_amount`, or `non_positive_amount`, respectively. Preserve the original amount and do not infer missing values.
- Consistent numeric amounts are required for customer lifetime value and opportunity-value analytics. The single-USD assumption avoids unsupported exchange-rate assumptions.

### Rejects and quarantine structure

- Every rejected source record is represented in the rejects output with the fields `run_id`, `business_date`, `rule_version`, `source_file`, `source_record_id`, `entity_id`, `reason_code`, and `original_row`.
- `original_row` preserves the complete source row as serialized JSON text. `source_record_id` is the source identifier (`lead_id`, `activity_id`, `opp_id`, `order_id`, or `ticket_id`), and `entity_id` is the resolved canonical lead ID where one exists, otherwise the source lead ID or source record ID as applicable.
- A source record with multiple issues produces one rejects row whose `reason_code` contains all applicable reason codes in deterministic pipe-delimited order. It does not produce duplicate cleaned records.
- Parent-resolution reasons and independent child-validation reasons are both retained. For example, a child linked to an email-quarantined lead can contain `quarantined_parent|invalid_date`.

These rules ensure that every rejected source row remains auditable without allowing unusable data into lifecycle, analytics, or queue outputs.

## 4. Lifecycle classification and activity scoring

Every cleaned lead receives exactly one lifecycle stage. Normalize source status values by ignoring casing. Evaluate conditions in this order and assign the first match:

1. **Customer:** at least one valid, retained order.
2. **Disqualified:** normalized source status is `disqualified`.
3. **Lost:** normalized source status is `lost`.
4. **SQL:** the lead meets the SQL criteria below.
5. **MQL:** the lead meets the MQL criteria below.
6. **Lead:** none of the above.

This means customers override Disqualified and Lost, while Disqualified and Lost override SQL and MQL.

SQL and MQL thresholds are defined only in the activity-scoring rules below; they are not invented as part of the precedence rule.

### Activity scoring

Use the inclusive rolling 30-day window **2026-10-18 through 2026-11-16**. Exclude activities after the business date. Remove exact duplicate activity records before scoring.

| Activity type | Points and rule |
|---|---|
| `web_visit` | +1, capped at 5 points per lead |
| `email_open` | +1, capped at 3 points per lead |
| `form_submit` | +5 per valid record |
| `call` | +3 per valid record |
| `meeting` | Direct SQL trigger |
| `demo_request` | Direct SQL trigger |

Count each valid non-capped scored record once. Qualification is:

- **Lead:** score below 5 with no direct SQL trigger.
- **MQL:** score at least 5 and below 10 with no direct SQL trigger.
- **Score-based SQL:** score at least 10 and at least one opportunity in active stage `Qualification`, `Proposal`, or `Negotiation`.
- **Direct SQL:** at least one `meeting` or `demo_request` in the scoring window, regardless of score.

Direct SQL triggers take precedence over numerical thresholds. `Closed Won` and `Closed Lost` are not active opportunity evidence. Engagement score and buying intent are separate signals.

The source explicitly contains the activity values `meeting` and `demo_request`. A `meeting` is treated as a direct SQL trigger, but the source does not establish whether it was booked, completed, or scheduled. A `demo_request` is treated as a direct SQL trigger because the source value explicitly represents a demo request. No other booking, completion, outcome, description, or intent information is assumed.

## 5. Customer and lead team routing (approved v1)

Lifecycle classification and team routing are separate decisions. The lifecycle stage is assigned using the precedence in Section 4. Team routing is then evaluated using the following ordered matrix so that every clean lead receives exactly one team, one priority, and one readable routing reason.

| Routing precedence | Condition | Team | Priority |
|---:|---|---|---|
| 1 | Customer with a high-severity open ticket | Service | P1 |
| 2 | Customer with an upcoming renewal and no high-severity open ticket | Renewals | P1 |
| 3 | Customer without a high-severity open ticket or upcoming renewal | Account Management | P2 |
| 4 | SQL with a direct SQL trigger | Inside Sales | P1 |
| 5 | SQL with an active opportunity | Inside Sales | P1 |
| 6 | SQL without a direct SQL trigger or active opportunity | Inside Sales | P2 |
| 7 | MQL | Inside Sales | P2 |
| 8 | Eligible inactive lead | Reactivation | P2 |
| 9 | Lost | Win-back | P2 |
| 10 | Disqualified | Marketing Nurture | P3 |
| 11 | Ordinary Lead | Marketing Nurture | P3 |

The matrix is evaluated from top to bottom. For a customer with both a high-severity open ticket and an upcoming renewal, Service takes precedence. For a customer without a high-severity open ticket but with an upcoming renewal, Renewals takes precedence over Account Management.

New-business routing defaults to Inside Sales. Enterprise Sales remains unused in v1 until an explicit enterprise classification or an approved company-size threshold is provided; company size must not be used with an invented threshold. Customer Success / Onboarding remains unused in v1 until an onboarding indicator or an approved onboarding time window is provided. Both are supported team categories but have no active v1 routing condition.

The Disqualified Marketing Nurture queue is a suppression/holding queue only. Disqualified leads must not trigger marketing communications or sales outreach. A routing reason must identify the evidence for the selected route, such as the ticket condition, renewal date, SQL trigger, opportunity stage, engagement score, inactivity condition, or lifecycle status.

Priority is assigned independently of lifecycle classification:

- **P1:** high-severity open customer ticket, upcoming customer renewal, direct SQL trigger, or SQL with an active opportunity.
- **P2:** other SQL, MQL, eligible reactivation, Lost/win-back, or ordinary customer account management.
- **P3:** Disqualified suppression/holding records and ordinary Leads.

Every clean lead must receive exactly one team, one priority, and one human-readable routing reason.

## 6. Customer lifetime value and renewal

- Use a 90-day upcoming renewal window based on 2026-11-16. A customer qualifies when at least one retained order has a `contract_end_date` from **2026-11-16 through 2027-02-14**, inclusive.
- Exclude contracts that expired before 2026-11-16. Use contract end date, not order creation date, for renewal eligibility.
- Customer lifetime value is the sum of the amounts of **all** retained orders associated with the customer, including multiple orders and orders outside the renewal window.
- Use the canonical lead/customer mapping from the deduplication rules so duplicate leads do not split order history.

The renewal window provides practical advance-planning time. Total retained order value represents customer lifetime value better than only the value of contracts currently approaching renewal.

## 7. Ticket prioritization

- Normalize ticket status and severity by trimming whitespace and ignoring capitalization.
- Status `Open`, `In Progress`, or `Escalated` is open. Status `Closed` or `Resolved` is closed. Status `Pending` is not open in v1.
- Severity `High` or `Critical` is high severity.
- Consider only valid, retained tickets linked to canonical customers.
- Identify customers with at least one ticket that is both open and high severity.
- Rank those customers by total customer lifetime value, highest first, using all retained orders rather than only renewal-window orders.
- Break ties with canonical `lead_id` in ascending lexicographical order.

`In Progress` can still represent an unresolved issue, and both `High` and `Critical` indicate issues requiring attention.

## 8. Historical rule changes and versioning

- Assign an explicit lifecycle-rule version beginning with `v1`.
- Every pipeline run records the business date and exact lifecycle-rule version used.
- Preserve previous run outputs and classifications. Do not silently reclassify historical records when rules change.
- New runs use the currently approved rule version.
- An approved rule change creates a new version, such as `v2`.
- A historical reclassification must be an explicit backfill under the new version. Preserve original and backfilled results so both versions remain auditable and comparable.

Versioned rules and preserved outputs make classifications reproducible and show which rules produced each result.

## Assumptions requiring business confirmation

The following assumptions are approved for the current v1 implementation. The questions document what should be confirmed before changing the rules.

- **Amounts are treated as USD.** V1 parses order and opportunity amounts without currency conversion. **Business question:** Are all source amounts actually USD, or should a future version support currency codes and exchange-rate conversion?
- **A `meeting` activity is a direct SQL trigger.** V1 treats a meeting as a direct SQL signal because the activity type is present, without assuming whether it was booked, completed, or successful. **Business question:** Should only booked or completed meetings trigger SQL, and should meeting outcome affect qualification?
- **Pending tickets are not open.** V1 treats `Open`, `In Progress`, and `Escalated` as open, while `Pending` is not open. **Business question:** Should Pending tickets count as unresolved for Service routing, and under what operational condition?

## 9. Technical choices

These choices are **APPROVED FOR V1**:

- Python for implementation.
- Pandas for data processing.
- SQLite for the relational warehouse.
- Pytest for automated testing.
- Pass `2026-11-16` as a business-date parameter.
- Run the pipeline as a nightly batch.
- Use full-refresh processing for each `business_date` and `rule_version` combination. A rerun of the same combination replaces its prior scoped outputs safely rather than duplicating records.
- Preserve outputs for other business dates or rule versions.
- Record run metadata and row counts for every source, cleaned entity, reject category, and operational queue.
- Preserve row-count records for every run ID, including reruns of an existing business-date/rule-version scope; only entity and queue outputs are replaced for that scope.
- Retain every non-rejected activity source row in `activities_clean`, including exact duplicates, and remove exact duplicate source rows only from the scoring input.
- Generate required CSV outputs in a run-specific staging directory and publish the complete output directory atomically before marking the database run successful.
- Do not implement incremental loading in v1.

## 10. Open questions and deferred decisions

The following work remains deferred:

- Detailed churn definitions and any win-back or reactivation eligibility rules beyond the approved v1 routing conditions.
- Future incremental loading, change-data capture, and historical daily stage snapshots.

