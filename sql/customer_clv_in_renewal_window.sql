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
