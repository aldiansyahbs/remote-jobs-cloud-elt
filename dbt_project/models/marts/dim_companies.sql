WITH jobs AS (
    SELECT *
    FROM {{ ref('stg_remote_jobs') }}
),

company_domain_counts AS (
    SELECT
        company_id,
        role_domain,
        COUNT(*) AS domain_postings,
        MAX(last_seen_at_utc) AS latest_domain_seen_at_utc
    FROM jobs
    GROUP BY company_id, role_domain
),

primary_domains AS (
    SELECT
        company_id,
        role_domain AS primary_role_domain
    FROM (
        SELECT
            company_id,
            role_domain,
            ROW_NUMBER() OVER (
                PARTITION BY company_id
                ORDER BY domain_postings DESC, latest_domain_seen_at_utc DESC, role_domain ASC
            ) AS _rn
        FROM company_domain_counts
    )
    WHERE _rn = 1
),

company_metrics AS (
    SELECT
        company_id,
        ARRAY_AGG(company_name ORDER BY last_seen_at_utc DESC, company_name ASC LIMIT 1)[OFFSET(0)] AS company_name,
        COUNT(*) AS total_postings,
        COUNTIF(is_indonesia_eligible) AS indonesia_eligible_postings,
        COUNTIF(has_salary) AS salary_disclosed_postings,
        ROUND(SAFE_DIVIDE(COUNTIF(has_salary), COUNT(*)) * 100.0, 2) AS salary_transparency_rate_pct,
        MIN(first_seen_at_utc) AS first_seen_at_utc,
        MAX(last_seen_at_utc) AS last_seen_at_utc
    FROM jobs
    GROUP BY company_id
)

SELECT
    m.company_id,
    m.company_name,
    m.total_postings,
    m.indonesia_eligible_postings,
    m.salary_disclosed_postings,
    m.salary_transparency_rate_pct,
    d.primary_role_domain,
    m.first_seen_at_utc,
    m.last_seen_at_utc
FROM company_metrics AS m
INNER JOIN primary_domains AS d
    ON m.company_id = d.company_id
