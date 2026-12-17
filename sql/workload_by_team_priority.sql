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
