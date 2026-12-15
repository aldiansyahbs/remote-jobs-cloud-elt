WITH staged AS (
    SELECT
        *,
        CONCAT(
            COALESCE(title, ''), ' ',
            COALESCE(tags, ''), ' ',
            COALESCE(description_text, '')
        ) AS _skill_corpus
    FROM {{ ref('stg_remote_jobs') }}
)

SELECT
    job_key,
    company_id,
    source,
    title,
    company_name,
    role_domain,
    region_scope,
    is_indonesia_eligible,
    employment_type,
    location_restrictions,
    min_salary,
    max_salary,
    midpoint_salary,
    salary_currency,
    has_salary,
    is_usd_salary,
    job_url,
    published_date,
    first_seen_at_utc,
    last_seen_at_utc,

    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(sql|postgresql|postgres|mysql|t-sql|pl/sql|sqlite)\b') AS skill_sql,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\bpython\b') AS skill_python,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\bdbt\b') AS skill_dbt,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(aws|amazon\s+web\s+services)\b') AS skill_aws,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(bigquery|big\s+query)\b') AS skill_bigquery,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(gcp|google\s+cloud|google\s+cloud\s+platform)\b') AS skill_gcp,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\bsnowflake\b') AS skill_snowflake,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(airflow|apache\s+airflow)\b') AS skill_airflow,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(spark|pyspark|apache\s+spark)\b') AS skill_spark,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(docker|dockerfile)\b') AS skill_docker,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(tableau|power\s*bi|looker|looker\s+studio)\b') AS skill_bi_tools,
    REGEXP_CONTAINS(_skill_corpus, r'(?i)\b(llms?|rag|genai|generative\s+ai|ai\s+agents?|openai|langchain)\b') AS skill_ai_llm
FROM staged
