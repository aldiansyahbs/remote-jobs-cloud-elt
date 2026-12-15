WITH source_raw AS (
    SELECT *
    FROM {{ source('raw_jobs', 'job_postings') }}
),

deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY job_key
            ORDER BY last_seen_at_utc DESC, first_seen_at_utc ASC
        ) AS _row_num
    FROM source_raw
),

cleaned AS (
    SELECT
        TRIM(job_key) AS job_key,
        LOWER(TRIM(source)) AS source,
        TRIM(source_job_id) AS source_job_id,
        COALESCE(NULLIF(TRIM(company_name), ''), 'Unknown') AS company_name,
        TRIM(title) AS title,
        NULLIF(TRIM(category), '') AS category,
        NULLIF(TRIM(tags), '') AS tags,
        NULLIF(TRIM(employment_type), '') AS employment_type,
        COALESCE(NULLIF(TRIM(location_restrictions), ''), 'Worldwide') AS location_restrictions,
        NULLIF(TRIM(salary_raw), '') AS salary_raw,
        CASE
            WHEN min_salary > 0 THEN CAST(min_salary AS FLOAT64)
            ELSE NULL
        END AS min_salary,
        CASE
            WHEN max_salary > 0 THEN CAST(max_salary AS FLOAT64)
            ELSE NULL
        END AS max_salary,
        UPPER(NULLIF(TRIM(salary_currency), '')) AS salary_currency,
        NULLIF(TRIM(description_text), '') AS description_text,
        NULLIF(TRIM(job_url), '') AS job_url,
        published_at_utc,
        DATE(published_at_utc) AS published_date,
        first_seen_at_utc,
        last_seen_at_utc
    FROM deduped
    WHERE _row_num = 1
),

enriched AS (
    SELECT
        *,
        LOWER(CONCAT(
            COALESCE(title, ''), ' ',
            COALESCE(category, ''), ' ',
            COALESCE(tags, '')
        )) AS _classification_text,
        LOWER(location_restrictions) AS _location_lower,
        CASE
            WHEN min_salary IS NOT NULL AND max_salary IS NOT NULL
                THEN ROUND((min_salary + max_salary) / 2.0, 2)
            WHEN min_salary IS NOT NULL
                THEN ROUND(min_salary, 2)
            WHEN max_salary IS NOT NULL
                THEN ROUND(max_salary, 2)
            ELSE NULL
        END AS midpoint_salary
    FROM cleaned
)

SELECT
    job_key,
    TO_HEX(MD5(LOWER(TRIM(COALESCE(company_name, 'Unknown'))))) AS company_id,
    source,
    source_job_id,
    company_name,
    title,
    category,
    tags,
    employment_type,
    location_restrictions,

    CASE
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(data engineer|analytics engineer|data analyst|business intelligence|bi engineer|bi analyst|bi developer|data warehouse|data platform|data architect|data analytics|data ops|dataops|analytics|etl|elt|dbt|bigquery|snowflake|tableau|power bi|looker)\b'
        ) THEN 'Data & Analytics'
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(machine learning|deep learning|artificial intelligence|generative ai|genai|llm|nlp|computer vision|mlops|ai engineer|ml engineer|data scientist|data science|applied scientist|research scientist|prompt engineer|ai researcher|ai|ml)\b'
        ) THEN 'AI & ML'
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(devops|devsecops|sre|site reliability|cloud engineer|cloud architect|platform engineer|infrastructure engineer|kubernetes|k8s|terraform|aws|gcp|azure|cloud|sysadmin|systems administrator|network engineer|security engineer|cybersecurity|infosec)\b'
        ) THEN 'Cloud & DevOps'
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(software|developer|frontend|front-end|backend|back-end|full.?stack|mobile|ios|android|web dev|qa engineer|quality assurance|test engineer|sdet|systems engineer|embedded|firmware|programmer|application engineer|staff engineer|principal engineer|senior engineer|engineering manager|cto|head of engineering|head of technology|vp of engineering)\b'
        ) THEN 'Software Engineering'
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(product manager|product management|product owner|product design|product designer|ux|ui|graphic design|graphic designer|visual design|brand design|motion graphics|video editor|creative director|designer|design)\b'
        ) THEN 'Product & Design'
        WHEN REGEXP_CONTAINS(
            _classification_text,
            r'\b(sales|marketing|customer success|customer support|customer service|account executive|account manager|business development|operations|ops|finance|accounting|accountant|bookkeep|recruiter|recruiting|talent|human resources|hr|people ops|legal|compliance|counsel|project manager|program manager|scrum master|executive assistant|office assistant|administrative|copywriter|content|seo|growth|partnerships|auditor|clinical|healthcare|consultant|analyst)\b'
        ) THEN 'Business & Ops'
        ELSE 'Other'
    END AS role_domain,

    CASE
        WHEN REGEXP_CONTAINS(_location_lower, r'\b(worldwide|anywhere|global|everywhere)\b')
            OR REGEXP_CONTAINS(_location_lower, r'^(remote|remote[\s-]*only)$')
            THEN 'Worldwide'
        WHEN REGEXP_CONTAINS(
            _location_lower,
            r'\b(indonesia|apac|asia|southeast asia|south east asia|sea|asean|singapore|malaysia|philippines|vietnam|thailand|australia|new zealand|india|japan|korea|taiwan|hong kong)\b'
        ) THEN 'APAC / Indonesia'
        WHEN REGEXP_CONTAINS(
            _location_lower,
            r'\b(emea|europe|eu|uk|united kingdom|england|scotland|ireland|germany|france|netherlands|spain|portugal|italy|poland|sweden|norway|denmark|finland|switzerland|austria|belgium|czech|romania|ukraine|israel|uae|dubai|south africa|africa|middle east)\b'
        ) THEN 'EMEA'
        WHEN REGEXP_CONTAINS(
            _location_lower,
            r'\b(americas|north america|south america|latin america|latam|usa|us|u\.s\.|united states|canada|mexico|brazil|argentina|colombia|chile|peru)\b'
        ) THEN 'Americas'
        ELSE 'Other / Specific'
    END AS region_scope,

    (
        REGEXP_CONTAINS(_location_lower, r'\b(worldwide|anywhere|global|everywhere)\b')
        OR REGEXP_CONTAINS(_location_lower, r'^(remote|remote[\s-]*only)$')
        OR REGEXP_CONTAINS(_location_lower, r'\b(indonesia|apac|asia|southeast asia|south east asia|sea|asean)\b')
    ) AS is_indonesia_eligible,

    salary_raw,
    min_salary,
    max_salary,
    midpoint_salary,
    salary_currency,
    (min_salary IS NOT NULL OR max_salary IS NOT NULL OR salary_raw IS NOT NULL) AS has_salary,
    (COALESCE(salary_currency, '') = 'USD' AND midpoint_salary IS NOT NULL) AS is_usd_salary,
    description_text,
    job_url,
    published_at_utc,
    published_date,
    first_seen_at_utc,
    last_seen_at_utc
FROM enriched
