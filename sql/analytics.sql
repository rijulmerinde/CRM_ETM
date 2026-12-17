-- Part C CRM lifecycle analytics.
-- Each section uses the same :run_id, :business_date, and :rule_version parameters
-- as the individual query files used by analytics_runner.py.

-- 1. Leads per lifecycle stage: the number of clean leads in each stage.

SELECT
    lifecycle_stage,
    COUNT(*) AS lead_count
FROM lead_classifications
WHERE run_id = :run_id
  AND business_date = :business_date
  AND rule_version = :rule_version
GROUP BY lifecycle_stage
ORDER BY lifecycle_stage;

-- Result from data/output/2026-11-16_v1/analytics/leads_per_lifecycle_stage.csv
-- lifecycle_stage,lead_count
-- Customer,62
-- Disqualified,11
-- Lead,84
-- Lost,7
-- MQL,34
-- SQL,42


-- 2. Workload by team and priority: all supported combinations, including zeroes.

WITH teams(team) AS (
    VALUES
        ('Inside Sales'),
        ('Enterprise Sales'),
        ('Customer Success / Onboarding'),
        ('Service'),
        ('Renewals'),
        ('Win-back'),
        ('Account Management'),
        ('Marketing Nurture'),
        ('Reactivation')
),
priorities(priority) AS (
    VALUES ('P1'), ('P2'), ('P3')
)
SELECT
    teams.team,
    priorities.priority,
    COUNT(work_queue.lead_id) AS assigned_lead_count
FROM teams
CROSS JOIN priorities
LEFT JOIN work_queue
    ON work_queue.team = teams.team
   AND work_queue.priority = priorities.priority
   AND work_queue.run_id = :run_id
   AND work_queue.business_date = :business_date
   AND work_queue.rule_version = :rule_version
GROUP BY teams.team, priorities.priority
ORDER BY teams.team, priorities.priority;

-- Result from data/output/2026-11-16_v1/analytics/workload_by_team_priority.csv
-- team,priority,assigned_lead_count
-- Account Management,P1,0
-- Account Management,P2,46
-- Account Management,P3,0
-- Customer Success / Onboarding,P1,0
-- Customer Success / Onboarding,P2,0
-- Customer Success / Onboarding,P3,0
-- Enterprise Sales,P1,0
-- Enterprise Sales,P2,0
-- Enterprise Sales,P3,0
-- Inside Sales,P1,42
-- Inside Sales,P2,34
-- Inside Sales,P3,0
-- Marketing Nurture,P1,0
-- Marketing Nurture,P2,0
-- Marketing Nurture,P3,63
-- Reactivation,P1,0
-- Reactivation,P2,32
-- Reactivation,P3,0
-- Renewals,P1,9
-- Renewals,P2,0
-- Renewals,P3,0
-- Service,P1,7
-- Service,P2,0
-- Service,P3,0
-- Win-back,P1,0
-- Win-back,P2,7
-- Win-back,P3,0


-- 3. Customer CLV in the renewal window: renewal eligibility uses one order,
-- while lifetime value sums every retained order for the canonical customer.

WITH renewal_customers AS (
    SELECT
        orders.canonical_lead_id,
        COUNT(*) AS renewal_order_count
    FROM orders_clean AS orders
    WHERE orders.run_id = :run_id
      AND orders.business_date = :business_date
      AND orders.rule_version = :rule_version
      AND date(orders.contract_end_date_parsed)
          BETWEEN date(:business_date) AND date(:business_date, '+90 day')
    GROUP BY orders.canonical_lead_id
),
customer_value AS (
    SELECT
        orders.canonical_lead_id,
        SUM(orders.amount_normalized) AS customer_lifetime_value
    FROM orders_clean AS orders
    WHERE orders.run_id = :run_id
      AND orders.business_date = :business_date
      AND orders.rule_version = :rule_version
    GROUP BY orders.canonical_lead_id
)
SELECT
    classifications.lead_id AS canonical_lead_id,
    customer_value.customer_lifetime_value,
    renewal_customers.renewal_order_count
FROM lead_classifications AS classifications
JOIN renewal_customers
    ON renewal_customers.canonical_lead_id = classifications.lead_id
JOIN customer_value
    ON customer_value.canonical_lead_id = classifications.lead_id
WHERE classifications.lifecycle_stage = 'Customer'
  AND classifications.run_id = :run_id
  AND classifications.business_date = :business_date
  AND classifications.rule_version = :rule_version
ORDER BY customer_value.customer_lifetime_value DESC, canonical_lead_id;

-- Result from data/output/2026-11-16_v1/analytics/customer_clv_in_renewal_window.csv
-- canonical_lead_id,customer_lifetime_value,renewal_order_count
-- L0019,120000.0,1
-- L0021,60000.0,1
-- L0031,60000.0,1
-- L0139,60000.0,1
-- L0175,60000.0,1
-- L0093,12000.0,1
-- L0121,12000.0,1
-- L0138,12000.0,1
-- L0212,12000.0,1
-- L0066,5000.0,1
-- L0123,5000.0,1
-- L0174,5000.0,1


-- 4. SQL-or-better share by source: SQL and Customer are the numerator;
-- all clean canonical leads from the source are the denominator.

SELECT
    leads.source,
    COUNT(*) AS total_lead_count,
    SUM(CASE
            WHEN classifications.lifecycle_stage IN ('SQL', 'Customer') THEN 1
            ELSE 0
        END) AS sql_or_better_lead_count,
    ROUND(
        100.0 * SUM(CASE
                        WHEN classifications.lifecycle_stage IN ('SQL', 'Customer') THEN 1
                        ELSE 0
                    END) / NULLIF(COUNT(*), 0),
        2
    ) AS sql_or_better_percentage
FROM leads_clean AS leads
JOIN lead_classifications AS classifications
    ON classifications.lead_id = leads.canonical_lead_id
   AND classifications.run_id = leads.run_id
   AND classifications.business_date = leads.business_date
   AND classifications.rule_version = leads.rule_version
WHERE leads.run_id = :run_id
  AND leads.business_date = :business_date
  AND leads.rule_version = :rule_version
GROUP BY leads.source
ORDER BY sql_or_better_percentage DESC, leads.source;

-- Result from data/output/2026-11-16_v1/analytics/sql_or_better_share_by_source.csv
-- source,total_lead_count,sql_or_better_lead_count,sql_or_better_percentage
-- Paid Search,34,18,52.94
-- Website,40,19,47.5
-- Referral,34,16,47.06
-- Trade Show,30,14,46.67
-- Webinar,34,13,38.24
-- Outbound,32,12,37.5
-- Partner,36,12,33.33


-- 5. High-severity open tickets by CLV: qualifying customers are ranked by
-- all-order CLV, then canonical lead ID ascending for ties.

WITH qualifying_tickets AS (
    SELECT
        tickets.canonical_lead_id,
        COUNT(*) AS qualifying_ticket_count
    FROM tickets_clean AS tickets
    WHERE tickets.run_id = :run_id
      AND tickets.business_date = :business_date
      AND tickets.rule_version = :rule_version
      AND tickets.status_normalized IN ('open', 'in_progress', 'escalated')
      AND tickets.severity_normalized IN ('high', 'critical')
    GROUP BY tickets.canonical_lead_id
),
customer_value AS (
    SELECT
        orders.canonical_lead_id,
        SUM(orders.amount_normalized) AS customer_lifetime_value
    FROM orders_clean AS orders
    WHERE orders.run_id = :run_id
      AND orders.business_date = :business_date
      AND orders.rule_version = :rule_version
    GROUP BY orders.canonical_lead_id
)
SELECT
    classifications.lead_id AS canonical_lead_id,
    customer_value.customer_lifetime_value,
    qualifying_tickets.qualifying_ticket_count,
    ROW_NUMBER() OVER (
        ORDER BY customer_value.customer_lifetime_value DESC,
                 classifications.lead_id ASC
    ) AS clv_rank
FROM qualifying_tickets
JOIN customer_value
    ON customer_value.canonical_lead_id = qualifying_tickets.canonical_lead_id
JOIN lead_classifications AS classifications
    ON classifications.lead_id = qualifying_tickets.canonical_lead_id
WHERE classifications.lifecycle_stage = 'Customer'
  AND classifications.run_id = :run_id
  AND classifications.business_date = :business_date
  AND classifications.rule_version = :rule_version
ORDER BY clv_rank;

-- Result from data/output/2026-11-16_v1/analytics/high_severity_open_tickets_by_clv.csv
-- canonical_lead_id,customer_lifetime_value,qualifying_ticket_count,clv_rank
-- L0118,120000.0,1,1
-- L0139,60000.0,1,2
-- L0175,60000.0,1,3
-- L0228,24000.0,1,4
-- L0133,12000.0,1,5
-- L0037,5000.0,1,6
-- L0123,5000.0,1,7
