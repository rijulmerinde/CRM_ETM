SELECT
    lifecycle_stage,
    COUNT(*) AS lead_count
FROM lead_classifications
WHERE run_id = :run_id
  AND business_date = :business_date
  AND rule_version = :rule_version
GROUP BY lifecycle_stage
ORDER BY lifecycle_stage;
