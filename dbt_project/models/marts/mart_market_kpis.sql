SELECT
    published_date,
    source,
    role_domain,
    region_scope,
    is_indonesia_eligible,
    COUNT(*) AS job_count,
    COUNT(DISTINCT company_id) AS unique_companies,
    COUNTIF(has_salary) AS salary_disclosed_count,
    ROUND(
        AVG(CASE WHEN is_usd_salary THEN midpoint_salary END),
        2
    ) AS avg_usd_midpoint_salary
FROM {{ ref('fct_job_postings') }}
GROUP BY
    published_date,
    source,
    role_domain,
    region_scope,
    is_indonesia_eligible
