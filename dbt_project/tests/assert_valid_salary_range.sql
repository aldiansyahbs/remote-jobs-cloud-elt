-- Custom singular test: fails if any row in fct_job_postings has min_salary > max_salary
SELECT
    job_key,
    source,
    title,
    min_salary,
    max_salary
FROM {{ ref('fct_job_postings') }}
WHERE min_salary IS NOT NULL
  AND max_salary IS NOT NULL
  AND min_salary > max_salary
