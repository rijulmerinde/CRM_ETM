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
