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
