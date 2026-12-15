WITH base AS (
    SELECT
        job_key,
        role_domain,
        is_indonesia_eligible,
        skill_sql,
        skill_python,
        skill_dbt,
        skill_aws,
        skill_bigquery,
        skill_gcp,
        skill_snowflake,
        skill_airflow,
        skill_spark,
        skill_docker,
        skill_bi_tools,
        skill_ai_llm
    FROM {{ ref('fct_job_postings') }}
),

unpivoted AS (
    SELECT
        b.job_key,
        b.role_domain,
        b.is_indonesia_eligible,
        skill.skill_name,
        skill.skill_category,
        skill.is_mentioned
    FROM base AS b
    CROSS JOIN UNNEST([
        STRUCT('SQL' AS skill_name, 'Programming & Query' AS skill_category, b.skill_sql AS is_mentioned),
        STRUCT('Python' AS skill_name, 'Programming & Query' AS skill_category, b.skill_python AS is_mentioned),
        STRUCT('dbt' AS skill_name, 'Warehouse & Transformation' AS skill_category, b.skill_dbt AS is_mentioned),
        STRUCT('AWS' AS skill_name, 'Cloud & Infra' AS skill_category, b.skill_aws AS is_mentioned),
        STRUCT('BigQuery' AS skill_name, 'Warehouse & Transformation' AS skill_category, b.skill_bigquery AS is_mentioned),
        STRUCT('GCP' AS skill_name, 'Cloud & Infra' AS skill_category, b.skill_gcp AS is_mentioned),
        STRUCT('Snowflake' AS skill_name, 'Warehouse & Transformation' AS skill_category, b.skill_snowflake AS is_mentioned),
        STRUCT('Airflow' AS skill_name, 'Warehouse & Transformation' AS skill_category, b.skill_airflow AS is_mentioned),
        STRUCT('Spark' AS skill_name, 'Warehouse & Transformation' AS skill_category, b.skill_spark AS is_mentioned),
        STRUCT('Docker' AS skill_name, 'Cloud & Infra' AS skill_category, b.skill_docker AS is_mentioned),
        STRUCT('BI Tools' AS skill_name, 'BI & AI' AS skill_category, b.skill_bi_tools AS is_mentioned),
        STRUCT('AI / LLM' AS skill_name, 'BI & AI' AS skill_category, b.skill_ai_llm AS is_mentioned)
    ]) AS skill
)

SELECT
    skill_name,
    skill_category,
    role_domain,
    is_indonesia_eligible,
    COUNTIF(is_mentioned) AS mention_count,
    COUNT(*) AS segment_job_count,
    ROUND(SAFE_DIVIDE(COUNTIF(is_mentioned), COUNT(*)) * 100.0, 2) AS mention_rate_pct
FROM unpivoted
GROUP BY
    skill_name,
    skill_category,
    role_domain,
    is_indonesia_eligible
