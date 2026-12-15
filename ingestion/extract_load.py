"""Multi-source remote jobs ingestion pipeline into BigQuery (Sandbox-safe).

Extracts remote job postings from two keyless public APIs:
  1. Remotive  (https://remotive.com/api/remote-jobs)
  2. Himalayas (https://himalayas.app/jobs/api?limit=20, cursor-paginated)

Harmonizes both feeds into a unified tabular schema and performs a
BigQuery Sandbox-safe idempotent upsert (read -> union -> deduplicate ->
WRITE_TRUNCATE load job, using zero DML MERGE/UPDATE/DELETE statements).
"""

from __future__ import annotations

import html
import logging
import os
import re
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

REMOTIVE_API_URL = "https://remotive.com/api/remote-jobs"
HIMALAYAS_API_URL = "https://himalayas.app/jobs/api"
HIMALAYAS_PAGE_LIMIT = 20
HIMALAYAS_MAX_PAGES = 10
HIMALAYAS_DELAY_SECONDS = 0.5
REQUEST_TIMEOUT_SECONDS = 30
DESCRIPTION_MAX_CHARS = 4000
RAW_TABLE_NAME = "job_postings"

USER_AGENT = "remote-jobs-cloud-elt/1.0 (+https://github.com/remote-jobs-cloud-elt)"

SCHEMA_COLUMNS = [
    "job_key",
    "source",
    "source_job_id",
    "company_name",
    "title",
    "category",
    "tags",
    "employment_type",
    "location_restrictions",
    "salary_raw",
    "min_salary",
    "max_salary",
    "salary_currency",
    "description_text",
    "job_url",
    "published_at_utc",
    "first_seen_at_utc",
    "last_seen_at_utc",
]

STRING_COLUMNS = [
    "job_key",
    "source",
    "source_job_id",
    "company_name",
    "title",
    "category",
    "tags",
    "employment_type",
    "location_restrictions",
    "salary_raw",
    "salary_currency",
    "description_text",
    "job_url",
]

FLOAT_COLUMNS = ["min_salary", "max_salary"]
TIMESTAMP_COLUMNS = ["published_at_utc", "first_seen_at_utc", "last_seen_at_utc"]

BQ_SCHEMA = [
    bigquery.SchemaField("job_key", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("source_job_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("company_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("tags", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("employment_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("location_restrictions", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("salary_raw", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("min_salary", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_salary", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("salary_currency", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("description_text", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("job_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("published_at_utc", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_seen_at_utc", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_seen_at_utc", "TIMESTAMP", mode="REQUIRED"),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# HTML Cleaning & Text Helpers
# ---------------------------------------------------------------------------


class _HTMLTextExtractor(HTMLParser):
    """Lightweight HTML-to-plain-text extractor preserving word boundaries."""

    _BLOCK_TAGS = {
        "p", "br", "div", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6",
        "tr", "td", "th", "section", "article", "header", "footer", "blockquote",
    }
    _SKIP_TAGS = {"script", "style"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: List[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        tag_lower = tag.lower()
        if tag_lower in self._SKIP_TAGS:
            self._skip_depth += 1
        elif tag_lower in self._BLOCK_TAGS and self._skip_depth == 0:
            self._parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        tag_lower = tag.lower()
        if tag_lower in self._SKIP_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1
        elif tag_lower in self._BLOCK_TAGS and self._skip_depth == 0:
            self._parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        return "".join(self._parts)


def strip_html_and_truncate(raw_html: Optional[str], max_chars: int = DESCRIPTION_MAX_CHARS) -> Optional[str]:
    """Strip HTML tags, normalize whitespace, and truncate cleanly to max_chars."""
    if not raw_html or not isinstance(raw_html, str):
        return None

    parser = _HTMLTextExtractor()
    parser.feed(raw_html)
    parser.close()

    text = html.unescape(parser.get_text())
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return None

    if len(text) <= max_chars:
        return text

    truncated = text[:max_chars]
    last_space = truncated.rfind(" ")
    if last_space >= max_chars - 100:
        truncated = truncated[:last_space]
    return truncated.rstrip()


def clean_str(value: Any) -> Optional[str]:
    """Convert non-empty values to stripped strings; return None if blank."""
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def to_float(value: Any) -> Optional[float]:
    """Safely cast numeric values to float, returning None when absent/invalid."""
    if value is None or value == "":
        return None
    try:
        num = float(value)
        if pd.isna(num):
            return None
        return num
    except (TypeError, ValueError):
        return None


def parse_utc_timestamp(value: Any) -> Optional[pd.Timestamp]:
    """Parse ISO strings or Unix epoch seconds into timezone-aware UTC Timestamps."""
    if value is None or value == "":
        return None
    try:
        if isinstance(value, (int, float)) and not pd.isna(value):
            return pd.Timestamp(datetime.fromtimestamp(float(value), tz=timezone.utc))
        ts = pd.to_datetime(value, utc=True, errors="coerce")
        return None if pd.isna(ts) else ts
    except (TypeError, ValueError, OSError):
        return None


def format_tags(values: Any, replace_hyphens: bool = False) -> Optional[str]:
    """Join a list of tag strings into a deduplicated comma-separated string."""
    if not values or not isinstance(values, list):
        return None
    seen = set()
    cleaned: List[str] = []
    for item in values:
        text = clean_str(item)
        if not text:
            continue
        if replace_hyphens:
            text = text.replace("-", " ")
        key = text.lower()
        if key not in seen:
            seen.add(key)
            cleaned.append(text)
    return ", ".join(cleaned) if cleaned else None


# ---------------------------------------------------------------------------
# HTTP Client
# ---------------------------------------------------------------------------


def build_http_session() -> requests.Session:
    """Create a requests Session with polite retries on transient HTTP errors."""
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return session


# ---------------------------------------------------------------------------
# Extractors & Schema Harmonizers
# ---------------------------------------------------------------------------


def fetch_remotive_jobs(session: requests.Session, run_ts: pd.Timestamp) -> List[Dict[str, Any]]:
    """Fetch remote jobs from Remotive with a single polite GET request."""
    logger.info("Fetching jobs from Remotive (%s)...", REMOTIVE_API_URL)
    response = session.get(REMOTIVE_API_URL, timeout=REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    raw_jobs = payload.get("jobs") or []

    records: List[Dict[str, Any]] = []
    for job in raw_jobs:
        raw_id = clean_str(job.get("id"))
        if not raw_id:
            continue

        location = clean_str(job.get("candidate_required_location")) or "Worldwide"

        records.append(
            {
                "job_key": f"remotive:{raw_id}",
                "source": "remotive",
                "source_job_id": raw_id,
                "company_name": clean_str(job.get("company_name")),
                "title": clean_str(job.get("title")),
                "category": clean_str(job.get("category")),
                "tags": format_tags(job.get("tags"), replace_hyphens=False),
                "employment_type": clean_str(job.get("job_type")),
                "location_restrictions": location,
                "salary_raw": clean_str(job.get("salary")),
                "min_salary": None,
                "max_salary": None,
                "salary_currency": None,
                "description_text": strip_html_and_truncate(job.get("description")),
                "job_url": clean_str(job.get("url")),
                "published_at_utc": parse_utc_timestamp(job.get("publication_date")),
                "first_seen_at_utc": run_ts,
                "last_seen_at_utc": run_ts,
            }
        )

    logger.info("Fetched %d rows from Remotive.", len(records))
    return records


def _build_himalayas_salary_raw(
    min_sal: Optional[float],
    max_sal: Optional[float],
    currency: Optional[str],
    period: Optional[str],
) -> Optional[str]:
    """Build a human-readable salary_raw string when Himalayas provides numeric bounds."""
    if min_sal is None and max_sal is None:
        return None

    if min_sal is not None and max_sal is not None:
        amount = f"{min_sal:g}-{max_sal:g}"
    elif min_sal is not None:
        amount = f"{min_sal:g}+"
    else:
        amount = f"up to {max_sal:g}"

    parts = [amount]
    if currency:
        parts.append(currency)
    if period:
        parts.append(f"({period})")
    return " ".join(parts)


def fetch_himalayas_jobs(session: requests.Session, run_ts: pd.Timestamp) -> List[Dict[str, Any]]:
    """Fetch up to 10 pages (~200 jobs) from Himalayas using nextCursor pagination."""
    logger.info(
        "Fetching up to %d pages (limit=%d) from Himalayas (%s)...",
        HIMALAYAS_MAX_PAGES,
        HIMALAYAS_PAGE_LIMIT,
        HIMALAYAS_API_URL,
    )

    records: List[Dict[str, Any]] = []
    cursor: Optional[str] = None
    pages_fetched = 0

    for page_num in range(1, HIMALAYAS_MAX_PAGES + 1):
        params: Dict[str, Any] = {"limit": HIMALAYAS_PAGE_LIMIT}
        if cursor:
            params["cursor"] = cursor

        response = session.get(HIMALAYAS_API_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        payload = response.json()
        raw_jobs = payload.get("jobs") or []
        pages_fetched = page_num

        if not raw_jobs:
            logger.info("Himalayas page %d returned 0 jobs; stopping pagination.", page_num)
            break

        for job in raw_jobs:
            guid = clean_str(job.get("guid")) or clean_str(job.get("applicationLink"))
            if not guid:
                continue

            parent_cats = job.get("parentCategories") or []
            sub_cats = job.get("categories") or []
            if parent_cats and clean_str(parent_cats[0]):
                category = clean_str(parent_cats[0])
            elif sub_cats and clean_str(sub_cats[0]):
                category = clean_str(sub_cats[0]).replace("-", " ")
            else:
                category = None

            loc_list = job.get("locationRestrictions") or []
            cleaned_locs = [clean_str(loc) for loc in loc_list if clean_str(loc)]
            location = ", ".join(cleaned_locs) if cleaned_locs else "Worldwide"

            min_sal = to_float(job.get("minSalary"))
            max_sal = to_float(job.get("maxSalary"))
            raw_currency = clean_str(job.get("currency"))
            salary_currency = raw_currency if (min_sal is not None or max_sal is not None) else None
            salary_period = clean_str(job.get("salaryPeriod"))
            salary_raw = _build_himalayas_salary_raw(min_sal, max_sal, salary_currency, salary_period)

            raw_desc = job.get("description") or job.get("excerpt")

            records.append(
                {
                    "job_key": f"himalayas:{guid}",
                    "source": "himalayas",
                    "source_job_id": guid,
                    "company_name": clean_str(job.get("companyName")),
                    "title": clean_str(job.get("title")),
                    "category": category,
                    "tags": format_tags(sub_cats, replace_hyphens=True),
                    "employment_type": clean_str(job.get("employmentType")),
                    "location_restrictions": location,
                    "salary_raw": salary_raw,
                    "min_salary": min_sal,
                    "max_salary": max_sal,
                    "salary_currency": salary_currency,
                    "description_text": strip_html_and_truncate(raw_desc),
                    "job_url": clean_str(job.get("applicationLink")) or guid,
                    "published_at_utc": parse_utc_timestamp(job.get("pubDate")),
                    "first_seen_at_utc": run_ts,
                    "last_seen_at_utc": run_ts,
                }
            )

        cursor = clean_str(payload.get("nextCursor"))
        if not cursor:
            logger.info("Himalayas returned no nextCursor after page %d; stopping pagination.", page_num)
            break

        if page_num < HIMALAYAS_MAX_PAGES:
            time.sleep(HIMALAYAS_DELAY_SECONDS)

    logger.info("Fetched %d rows from Himalayas across %d pages.", len(records), pages_fetched)
    return records


# ---------------------------------------------------------------------------
# DataFrame Normalization & BigQuery Sandbox-Safe Upsert
# ---------------------------------------------------------------------------


def normalize_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce exact column order and BigQuery-compatible dtypes on a DataFrame."""
    if df.empty:
        df = pd.DataFrame(columns=SCHEMA_COLUMNS)
    else:
        for col in SCHEMA_COLUMNS:
            if col not in df.columns:
                df[col] = None
        df = df[SCHEMA_COLUMNS].copy()

    for col in STRING_COLUMNS:
        df[col] = df[col].where(pd.notna(df[col]), None)
        df[col] = df[col].map(lambda v: None if v is None else str(v))

    for col in FLOAT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

    for col in TIMESTAMP_COLUMNS:
        df[col] = pd.to_datetime(df[col], utc=True, errors="coerce").astype("datetime64[us, UTC]")

    return df


def load_env_config() -> Tuple[str, str, str]:
    """Load environment configuration from .env and resolve GCP credentials path."""
    load_dotenv(PROJECT_ROOT / ".env")

    project_id = os.getenv("GCP_PROJECT_ID", "remote-jobs-elt")
    dataset_raw = os.getenv("GCP_DATASET_RAW", "raw_jobs")
    gcp_location = os.getenv("GCP_LOCATION", "US")
    creds_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "./gcp-key.json")

    resolved_creds = Path(creds_path)
    if not resolved_creds.is_absolute():
        candidate = (PROJECT_ROOT / resolved_creds).resolve()
        if candidate.exists():
            resolved_creds = candidate
        else:
            resolved_creds = resolved_creds.resolve()

    if not resolved_creds.exists():
        raise FileNotFoundError(
            f"GCP credentials file not found at {resolved_creds}. "
            "Check GOOGLE_APPLICATION_CREDENTIALS in .env."
        )

    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(resolved_creds)
    return project_id, dataset_raw, gcp_location


def ensure_dataset(client: bigquery.Client, project_id: str, dataset_id: str, location: str) -> None:
    """Create the target BigQuery dataset if it does not already exist."""
    dataset_ref = bigquery.Dataset(f"{project_id}.{dataset_id}")
    dataset_ref.location = location
    client.create_dataset(dataset_ref, exists_ok=True)


def read_existing_table(client: bigquery.Client, table_id: str) -> Tuple[bool, pd.DataFrame]:
    """Read all existing rows from raw_jobs.job_postings if the table exists."""
    try:
        table = client.get_table(table_id)
    except NotFound:
        logger.info("Table %s does not exist yet; starting initial load.", table_id)
        return False, normalize_dataframe(pd.DataFrame())

    existing_df = client.list_rows(table).to_dataframe()
    existing_df = normalize_dataframe(existing_df)
    logger.info("Read %d existing rows from %s.", len(existing_df), table_id)
    return True, existing_df


def merge_and_deduplicate(existing_df: pd.DataFrame, new_df: pd.DataFrame) -> Tuple[pd.DataFrame, int]:
    """Union existing and newly fetched rows, deduplicating on job_key.

    Preserves the earliest first_seen_at_utc per job_key while retaining the
    latest metadata and latest last_seen_at_utc.
    """
    new_deduped = new_df.drop_duplicates(subset=["job_key"], keep="first").copy()
    existing_keys = set(existing_df["job_key"].dropna())
    new_keys = set(new_deduped["job_key"].dropna())
    net_new_rows = len(new_keys - existing_keys)

    if existing_df.empty:
        return normalize_dataframe(new_deduped), net_new_rows

    existing_tagged = existing_df.copy()
    existing_tagged["_batch_priority"] = 0
    new_tagged = new_deduped.copy()
    new_tagged["_batch_priority"] = 1

    combined = pd.concat([existing_tagged, new_tagged], ignore_index=True)

    earliest_first_seen = combined.groupby("job_key")["first_seen_at_utc"].min()

    deduped = (
        combined.sort_values(
            by=["last_seen_at_utc", "_batch_priority"],
            ascending=[True, True],
            kind="mergesort",
        )
        .drop_duplicates(subset=["job_key"], keep="last")
        .drop(columns=["_batch_priority"])
        .copy()
    )

    deduped["first_seen_at_utc"] = deduped["job_key"].map(earliest_first_seen)
    deduped = deduped.reset_index(drop=True)
    return normalize_dataframe(deduped), net_new_rows


def write_table_truncate(
    client: bigquery.Client,
    df: pd.DataFrame,
    table_id: str,
    location: str,
) -> None:
    """Load the deduplicated DataFrame via WRITE_TRUNCATE with an explicit schema."""
    job_config = bigquery.LoadJobConfig(
        schema=BQ_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    load_job = client.load_table_from_dataframe(
        df,
        table_id,
        job_config=job_config,
        location=location,
    )
    load_job.result()
    logger.info("Loaded %d rows into %s via WRITE_TRUNCATE.", len(df), table_id)


def verify_bigquery_counts(
    client: bigquery.Client,
    table_id: str,
    location: str,
) -> Tuple[int, int, Dict[str, int]]:
    """Verify final row count, distinct job_key count, and per-source breakdown."""
    query = f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT job_key) AS distinct_job_keys
        FROM `{table_id}`
    """
    summary_row = next(iter(client.query(query, location=location).result()))
    total_rows = int(summary_row["total_rows"])
    distinct_keys = int(summary_row["distinct_job_keys"])

    source_query = f"""
        SELECT source, COUNT(*) AS row_count
        FROM `{table_id}`
        GROUP BY source
        ORDER BY source
    """
    source_counts = {
        row["source"]: int(row["row_count"])
        for row in client.query(source_query, location=location).result()
    }
    return total_rows, distinct_keys, source_counts


def main() -> None:
    project_id, dataset_raw, gcp_location = load_env_config()
    table_id = f"{project_id}.{dataset_raw}.{RAW_TABLE_NAME}"
    run_ts = pd.Timestamp(datetime.now(timezone.utc))

    logger.info("=== Starting Multi-Source Remote Jobs Ingestion ===")
    logger.info("Target BigQuery table: %s (location=%s)", table_id, gcp_location)

    session = build_http_session()
    try:
        remotive_rows = fetch_remotive_jobs(session, run_ts)
        himalayas_rows = fetch_himalayas_jobs(session, run_ts)
    finally:
        session.close()

    combined_new_rows = remotive_rows + himalayas_rows
    if not combined_new_rows:
        raise RuntimeError("No job records fetched from either Remotive or Himalayas; aborting load.")

    new_df = normalize_dataframe(pd.DataFrame(combined_new_rows))

    client = bigquery.Client(project=project_id, location=gcp_location)
    ensure_dataset(client, project_id, dataset_raw, gcp_location)

    _, existing_df = read_existing_table(client, table_id)
    existing_count = len(existing_df)

    final_df, net_new_rows = merge_and_deduplicate(existing_df, new_df)
    write_table_truncate(client, final_df, table_id, gcp_location)

    verified_total, verified_distinct, source_counts = verify_bigquery_counts(
        client, table_id, gcp_location
    )
    duplicate_keys = verified_total - verified_distinct

    logger.info("=== Ingestion Summary ===")
    logger.info("Rows fetched - Remotive   : %d", len(remotive_rows))
    logger.info("Rows fetched - Himalayas  : %d", len(himalayas_rows))
    logger.info("Existing rows in BigQuery : %d", existing_count)
    logger.info("Net new rows added        : %d", net_new_rows)
    logger.info("Final rows verified in BQ : %d (distinct job_key: %d, duplicates: %d)", verified_total, verified_distinct, duplicate_keys)
    logger.info("Final breakdown by source : %s", source_counts)

    if duplicate_keys != 0:
        raise RuntimeError(
            f"Idempotency check failed: found {duplicate_keys} duplicate job_key records in {table_id}."
        )


if __name__ == "__main__":
    main()
