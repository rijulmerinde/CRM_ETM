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
