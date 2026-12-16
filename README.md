# Remote Jobs Cloud ELT

This project runs a daily ELT pipeline over global remote tech and data job postings using Python, Google BigQuery Sandbox, dbt Core, GitHub Actions, and Looker Studio.

Every day at 01:00 UTC (08:00 WIB), GitHub Actions pulls listings from the Remotive and Himalayas APIs, maps them into one 18-column schema, and loads them into BigQuery without paid DML statements. dbt Core then builds a star schema and two reporting marts, finishing each run with 47 automated tests.

[Open the live Looker Studio dashboard](https://datastudio.google.com/reporting/702f4aef-d064-4ea9-9527-e0581e683491)

![Remote Tech Job Market Dashboard](assets/looker_dashboard.png)

## Cloud ELT architecture

```mermaid
flowchart LR
    subgraph Sources["Public Remote Job APIs"]
        R["Remotive API (1 GET request)"]
        H["Himalayas API (cursor pagination, up to 10 pages)"]
    end

    subgraph Orchestration["GitHub Actions (daily at 01:00 UTC / 08:00 WIB)"]
        PY["ingestion/extract_load.py (schema harmonizer + idempotent loader)"]
        DBT["dbt Core 1.10 (5 models + 47 automated tests)"]
    end

    subgraph BQ["Google BigQuery Sandbox (US)"]
        RAW["raw_jobs.job_postings"]
        STG["analytics_marts.stg_remote_jobs (view)"]
        STAR["dim_companies & fct_job_postings (tables)"]
        MARTS["mart_market_kpis & mart_skill_demand (tables)"]
    end

    BI["Looker Studio Dashboard"]

    R --> PY
    H --> PY
    PY -->|"read, deduplicate, WRITE_TRUNCATE"| RAW
    RAW --> STG
    STG --> STAR
    STAR --> MARTS
    DBT -.->|"builds & tests"| STG
    DBT -.->|"builds & tests"| STAR
    DBT -.->|"builds & tests"| MARTS
    MARTS --> BI
    STAR --> BI
```

## Engineering decisions and constraints solved

### Multi-source schema harmonization

Remotive and Himalayas return different JSON structures. Remotive sends ISO 8601 publication timestamps, free-text salary strings, and an integer `id` in one request (rate-limited to 2 requests per minute). Himalayas uses cursor pagination (`?limit=20&cursor=<nextCursor>`), Unix epoch timestamps, structured `minSalary` and `maxSalary` numbers, and a `guid` URL.

`ingestion/extract_load.py` makes one GET call to Remotive and paginates up to 10 pages (~200 recent postings) from Himalayas with a 0.5-second pause between pages and retry handling. It maps both responses into an 18-column table with a deterministic `job_key` (`remotive:<id>` or `himalayas:<guid>`). Job descriptions pass through an HTML parser that inserts spaces at block tags and truncates at 4,000 characters on word boundaries so SQL regexes in dbt can scan for skill terms without splitting words across HTML tags.

### Zero-cost BigQuery Sandbox idempotency

BigQuery Sandbox blocks DML statements (`MERGE`, `UPDATE`, and `DELETE`), so SQL upserts and dbt incremental models fail without a billing account. To track job history at zero cost, `ingestion/extract_load.py` reads the existing `raw_jobs.job_postings` table with `list_rows`, unions it with the new batch, deduplicates on `job_key`, and reloads the table via `load_table_from_dataframe` using `WRITE_TRUNCATE` and an explicit schema.

Deduplication keeps the earliest `first_seen_at_utc` for each posting while updating its metadata and `last_seen_at_utc` from the latest run. Across consecutive daily runs, the table grew from 212 initial postings to 612 unique postings with zero duplicate `job_key` rows.

### dbt version pinning and automated testing

Installing `dbt-bigquery` without an upper bound on `dbt-core` can pull `dbt-core` 2.0 alpha (dbt Fusion), which depends on the BigQuery Storage Read API and fails on BigQuery Sandbox. `requirements.txt` pins `dbt-core<2.0` so the pipeline stays on stable `dbt-core` 1.10 and `dbt-bigquery` over the BigQuery REST API. Staging models materialize as views and mart models materialize as tables inside `analytics_marts`.

`fct_job_postings` computes 12 case-insensitive, word-boundary regex skill flags (`skill_sql`, `skill_python`, `skill_dbt`, `skill_aws`, `skill_bigquery`, `skill_gcp`, `skill_snowflake`, `skill_airflow`, `skill_spark`, `skill_docker`, `skill_bi_tools`, and `skill_ai_llm`) across each posting's title, tags, and plain-text description. Each run ends with `dbt test`, which runs 47 checks: `unique` and `not_null` tests on source and model keys, a foreign-key `relationships` check from `fct_job_postings.company_id` to `dim_companies.company_id`, `accepted_values` tests on `source`, `role_domain`, `region_scope`, and `skill_category`, and a custom singular test (`dbt_project/tests/assert_valid_salary_range.sql`) that fails if any row has `min_salary > max_salary`.

### Geographic classification nuance

Remote job boards mix region-wide postings with country-restricted ones. In `stg_remote_jobs.sql`, `region_scope` groups location text into `Americas`, `EMEA`, `APAC`, `Worldwide`, and `Other / Specific`. In the current dataset, `region_scope = 'APAC'` makes up 11.9% of postings (73 jobs), including country-locked listings limited to Australia or India. A separate boolean column, `is_indonesia_eligible`, isolates roles open to applicants in Indonesia (postings marked Worldwide, Anywhere, Global, APAC-wide, Southeast Asia, or explicitly listing Indonesia), which is 5.1% of postings (31 jobs).

## Live market snapshot and data dictionary

Current metrics from `remote-jobs-elt.analytics_marts` and the live Looker Studio report:

- Active remote postings: 612 across 391 hiring companies
- Indonesia-eligible roles: 5.1% (31 postings), compared with 11.9% (73 postings) in `region_scope = 'APAC'`
- Average disclosed annual USD salary: $139,432 (dashboard annual USD scorecard)
- Technical skill mentions: AI / LLM (53), SQL (46), Python (39), AWS (30), GCP (22), Docker (16), BI Tools (12), dbt (5), BigQuery (3), Snowflake (3), Airflow (2), Spark (2)

| Model | Materialization | Rows | Grain and purpose |
| --- | --- | ---: | --- |
| `stg_remote_jobs` | `view` | 612 | 1 row per `job_key`. Deduplicates raw postings, hashes normalized `company_name` into `company_id`, classifies `role_domain`, `region_scope`, and `is_indonesia_eligible`, and sanitizes salary fields. |
| `dim_companies` | `table` | 391 | 1 row per `company_id`. Company dimension with total postings, Indonesia-eligible counts, salary transparency rate, and `primary_role_domain`. |
| `fct_job_postings` | `table` | 612 | 1 row per `job_key`. Fact table joined to `dim_companies` on `company_id`, with 12 boolean skill flags. |
| `mart_market_kpis` | `table` | 85 | 1 row per `published_date`, `source`, `role_domain`, `region_scope`, and `is_indonesia_eligible`. Pre-aggregated posting counts, unique companies, salary disclosure counts, and average USD midpoint salary. |
| `mart_skill_demand` | `table` | 168 | 1 row per `skill_name`, `role_domain`, and `is_indonesia_eligible`. Unpivoted table with `skill_category`, `mention_count`, `segment_job_count`, and `mention_rate_pct` for Looker Studio charts. |

## Local setup and reproduction

### 1. BigQuery Sandbox setup

1. Create a GCP project in the [BigQuery Sandbox](https://console.cloud.google.com/bigquery) (no credit card required) and create two datasets in region `US`: `raw_jobs` and `analytics_marts`.
2. Create a Service Account under IAM & Admin and assign `BigQuery Data Editor` and `BigQuery Job User`.
3. Generate a JSON key for that Service Account and save it as `gcp-key.json` in the repository root (excluded by `.gitignore`).

### 2. Environment and Python dependencies

Copy `.env.example` to `.env` and set `GCP_PROJECT_ID` to your project ID:

```bash
cp .env.example .env
```

```dotenv
GCP_PROJECT_ID=remote-jobs-elt
GCP_DATASET_RAW=raw_jobs
GCP_DATASET_MARTS=analytics_marts
GCP_LOCATION=US
GOOGLE_APPLICATION_CREDENTIALS=./gcp-key.json
```

Create a virtual environment and install dependencies:

```bash
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
```

### 3. Run ingestion, dbt models, and tests

Run the loader twice in a row to verify that the second run adds zero duplicate `job_key` rows:

```bash
.venv/bin/python ingestion/extract_load.py
```

Export `.env` variables and run dbt from the repository root:

```bash
set -a && source .env && set +a
.venv/bin/dbt debug --project-dir dbt_project --profiles-dir dbt_project
.venv/bin/dbt run --project-dir dbt_project --profiles-dir dbt_project
.venv/bin/dbt test --project-dir dbt_project --profiles-dir dbt_project
```

### 4. GitHub Actions daily automation

`.github/workflows/daily_elt.yml` runs the pipeline daily at `01:00 UTC` (`08:00 WIB`) and supports manual runs via `workflow_dispatch`.

1. In your GitHub repository, open Settings > Secrets and variables > Actions and add a repository secret named `GCP_SA_KEY` with the full JSON contents of `gcp-key.json`.
2. Update `GCP_PROJECT_ID` in `.github/workflows/daily_elt.yml` if your GCP project uses a different ID.
3. Trigger the workflow from the Actions tab to verify the cloud run. The job writes `GCP_SA_KEY` to `/tmp/gcp-key.json` with `chmod 600` and removes it in an `if: always()` cleanup step.
