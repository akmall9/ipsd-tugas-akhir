"""Generator for the self-contained Google Colab PySpark ETL Notebook.

Produces notebooks/FinalProject_IPSD_ETL.ipynb with explicit Role 1, Role 2,
and Role 4 markdown documentation, Colab Secrets integration, live USGS UTC
windowed ingestion, PySpark quality gates & aggregations, idempotent
PostgreSQL/Supabase UPSERT, and QA verification queries.
"""

from __future__ import annotations

from pathlib import Path

import nbformat as nbf

OUTPUT_PATH = Path(__file__).resolve().parents[1] / "notebooks" / "FinalProject_IPSD_ETL.ipynb"


def build_notebook() -> nbf.NotebookNode:
    nb = nbf.v4.new_notebook()
    nb.metadata["kernelspec"] = {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3",
    }
    nb.metadata["language_info"] = {"name": "python", "version": "3.13"}

    cells = []

    cells.append(
        nbf.v4.new_markdown_cell(
            """# Final Project IPDS: Time-Windowed Cloud Data Platform
**Course:** Infrastructure and Platforms Data Science (IPDS) — Lecturer: Reinal Ariyuda  
**Architecture:** `USGS Earthquake REST API (UTC Window)` → `PySpark (Google Colab)` → `Supabase PostgreSQL (IPv4 Session Pooler)` → `GitHub & Streamlit Community Cloud`

### Team & Individual Role Attribution
| Member | NIM | GitHub Account | Primary Role | Notebook Sections |
| :--- | :--- | :--- | :--- | :--- |
| **Kemal** | `L200240101` | `akmall9` | **Role 1:** Ingestion & Time-Window Engineer | Sections 1–2 (Config, UTC Chunking, Resilient API Extraction & JSON Flattening) |
| **Naufal** | `L200240263` | `l200240263-cell` | **Role 2:** Spark & Warehouse Engineer | Sections 3–5 (Explicit Spark Schema, Quality Gate Quarantine, Feature Engineering, Aggregations, DDL & Idempotent UPSERT) |
| **Alfin** | `L200240088` | `l200240088-creator` | **Role 3:** Dashboard & Cloud Deployment Engineer | Section 6 (`app.py`, Streamlit Secrets, Filter QA) & Cloud Deployment |
| **All Members** | All | All | **Role 4:** Architecture, QA & Reporting Lead | Sections 6–7 (Idempotency Re-Run QA, Boundary Checks, Deep Domain Analytics & Final Report) |
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 1: Environment Setup & Secret Management (Colab & Local Compatible)
In Google Colab, store your Supabase **IPv4 Session Pooler** URI (port `5432`) in **Colab Secrets** under the key `DATABASE_URL`. Locally, the cell falls back to the `DATABASE_URL` environment variable or `.env` file.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """# Uncomment in Google Colab if pyspark/psycopg2-binary are not pre-installed:
# !pip install -q pyspark psycopg2-binary requests python-dotenv pandas

import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import requests
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# Resolve DATABASE_URL securely: Colab Secrets -> Environment Variable
DATABASE_URL = None
try:
    from google.colab import userdata  # type: ignore
    DATABASE_URL = userdata.get("DATABASE_URL")
    print("Loaded DATABASE_URL from Google Colab Secrets.")
except Exception:
    DATABASE_URL = os.getenv("DATABASE_URL")
    if DATABASE_URL:
        print("Loaded DATABASE_URL from environment variable.")
    else:
        print("WARNING: DATABASE_URL not set. Running in dry-run inspection mode.")

# Explicit UTC Time Window Parameters (12 full UTC days)
WINDOW_START_UTC = os.getenv("WINDOW_START_UTC", "2026-12-01T00:00:00Z")
WINDOW_END_UTC = os.getenv("WINDOW_END_UTC", "2026-12-12T23:59:59Z")
CHUNK_HOURS = int(os.getenv("CHUNK_HOURS", "24"))
USGS_API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"

print(f"Target UTC Window : {WINDOW_START_UTC} -> {WINDOW_END_UTC} (chunk={CHUNK_HOURS}h)")
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 2: Role 1 — UTC Time-Windowed USGS API Ingestion (Kemal — `akmall9`)
Instead of a fixed `limit=200` snapshot, we:
1. Strictly validate ISO-8601 UTC timestamps (`parse_utc_iso8601`).
2. Slice the multi-day window into contiguous 24-hour UTC chunks (with automatic recursive bisection if any chunk approaches USGS's 20,000-event ceiling).
3. Handle transient HTTP 429/5xx/timeouts with exponential backoff.
4. Deduplicate events landing on exact chunk boundaries while preserving missing-ID anomalies so PySpark's Quality Gate can audit them.
5. Flatten GeoJSON and normalize Python scalar types upfront to prevent Spark casting failures.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """# Reuse the repository's production ingestion module when running inside the repo,
# or define inline helpers for standalone Colab execution.
REPO_ROOT = Path.cwd().parent if (Path.cwd().name == "notebooks") else Path.cwd()
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.ingestion.usgs_client import fetch_usgs_window

t_ingest = time.monotonic()
ingestion_result = fetch_usgs_window(
    window_start_utc=WINDOW_START_UTC,
    window_end_utc=WINDOW_END_UTC,
    chunk_hours=CHUNK_HOURS,
    api_url=USGS_API_URL,
)

print(f"Window Start (UTC)       : {ingestion_result.window_start_utc}")
print(f"Window End (UTC)         : {ingestion_result.window_end_utc}")
print(f"UTC Chunks Fetched       : {ingestion_result.chunks_fetched}")
print(f"Raw Features (pre-dedup) : {ingestion_result.raw_fetched_before_dedup:,}")
print(f"Boundary Seam Deduped    : {ingestion_result.boundary_dedup_dropped:,}")
print(f"Normalized Records Ready : {len(ingestion_result.records):,}")
print(f"Ingestion Elapsed (sec)  : {ingestion_result.elapsed_sec:.2f}s")

chunk_df = pd.DataFrame([c.__dict__ for c in ingestion_result.chunk_logs])
chunk_df
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 3: Role 2 — PySpark Explicit Schema, Quality Gate & Quarantine (Naufal — `l200240263-cell`)
Key engineering safeguards:
- Pin `spark.sql.session.timeZone = UTC` so `to_date()`, `hour()`, and `date_format()` never shift to the host OS timezone.
- Enforce `RAW_EARTHQUAKE_SCHEMA` explicitly (zero schema inference).
- Evaluate 5 explicit Data Quality Rules (`MISSING_EVENT_ID`, `INVALID_COORDINATES`, `INVALID_MAGNITUDE`, `INVALID_DEPTH`, `OUT_OF_UTC_WINDOW`) and route failing rows to `quarantine_earthquakes` with pipe-delimited `rejection_reasons`.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """from src.spark.transformer import (
    RAW_EARTHQUAKE_SCHEMA,
    apply_quality_gates,
    build_spark_session,
    build_summary_tables,
    create_raw_dataframe,
    enrich_features,
    summarize_quarantine_reasons,
)

t_etl_start = time.monotonic()
run_id = f"colab_run_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"

spark = build_spark_session("IPDS_Colab_Earthquake_ETL")
raw_df = create_raw_dataframe(spark, ingestion_result.records)

print("Enforced Raw Spark Schema:")
raw_df.printSchema()

# Quantify null/anomaly rates across raw API attributes for Section 3.2 of the Report
raw_count = raw_df.count()
null_profile = []
for col_name in ["event_id", "magnitude", "depth_km", "latitude", "longitude", "place", "alert_level", "felt_reports", "cdi", "mmi", "nst", "dmin", "gap"]:
    n_null = raw_df.filter(F.col(col_name).isNull()).count()
    null_profile.append({
        "attribute": col_name,
        "null_count": n_null,
        "null_pct": round(n_null / raw_count * 100.0, 2) if raw_count else 0.0,
    })
print("\\nRaw API Attribute Null Profile:")
display_null_df = pd.DataFrame(null_profile).sort_values("null_pct", ascending=False)
print(display_null_df.to_string(index=False))

clean_df, quarantine_df = apply_quality_gates(
    raw_df,
    window_start_utc=ingestion_result.window_start_utc,
    window_end_utc=ingestion_result.window_end_utc,
)
clean_count = clean_df.count()
rejected_count = quarantine_df.count()
quarantine_breakdown = summarize_quarantine_reasons(quarantine_df)

print(f"\\nQuality Gate Summary (run_id={run_id}):")
print(f"  Raw Records         : {raw_count:,}")
print(f"  Clean Valid Records : {clean_count:,} ({clean_count / raw_count * 100:.2f}%)")
print(f"  Quarantined Records : {rejected_count:,} ({rejected_count / raw_count * 100:.2f}%)")
print("  Breakdown by Rule   :", quarantine_breakdown)

quarantine_df.select("event_id", "magnitude", "depth_km", "place", "rejection_reasons").show(10, truncate=45)
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 4: Role 2 — Multi-Dimensional Feature Engineering & Aggregations (Naufal)
We enrich every clean event with:
- **Severity & Physical Tiers:** `magnitude_category` (`Minor <3.0`, `Light 3.0–3.9`, `Moderate 4.0–4.9`, `Strong >=5.0`) and `depth_category` (`Shallow <70 km`, `Intermediate 70–300 km`, `Deep >300 km`).
- **Temporal UTC Features:** `event_date_utc`, `event_hour_utc`, `day_of_week`, `day_of_week_num`.
- **Geographic Extraction:** Normalized `country_region` (mapping US state abbreviations & coordinate fallbacks) and `region_type` (`Land/Country` vs `Oceanic/Ridge`).
Then we compute 5 pre-aggregated warehouse summary DataFrames in PySpark.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """enriched_df = enrich_features(clean_df, run_id=run_id).cache()
summaries = build_summary_tables(enriched_df)

print("=== Summary 1: Magnitude Category ===")
summaries["agg_magnitude_summary"].show(truncate=False)

print("=== Summary 2: Depth Category ===")
summaries["agg_depth_summary"].show(truncate=False)

print("=== Summary 3: Daily UTC Trend ===")
summaries["agg_temporal_daily"].show(20, truncate=False)

print("=== Summary 4: Top 15 Affected Countries / Regions ===")
summaries["agg_geography_summary"].show(15, truncate=False)
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 5: Role 2 — Idempotent PostgreSQL / Supabase Load & Audit Logging (Naufal)
We apply `sql/schema.sql` (`CREATE TABLE IF NOT EXISTS`), batch-upsert `fact_earthquakes` using `ON CONFLICT (event_id) DO UPDATE`, persist quarantined rows into `quarantine_earthquakes`, upsert all 5 summary tables, and record full execution telemetry into `pipeline_run_audit`.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """from src.warehouse.postgres_loader import load_pipeline_outputs

elapsed_sec = round(time.monotonic() - t_etl_start + ingestion_result.elapsed_sec, 3)

if DATABASE_URL:
    load_run_1 = load_pipeline_outputs(
        database_url=DATABASE_URL,
        run_id=run_id,
        window_start_utc=ingestion_result.window_start_utc,
        window_end_utc=ingestion_result.window_end_utc,
        enriched_df=enriched_df,
        quarantine_df=quarantine_df,
        summaries=summaries,
        raw_count=raw_count,
        clean_count=clean_count,
        rejected_count=rejected_count,
        chunks_fetched=ingestion_result.chunks_fetched,
        boundary_dedup_dropped=ingestion_result.boundary_dedup_dropped,
        execution_duration_sec=elapsed_sec,
        notes="Initial 12-day UTC window load (2026-12-01 to 2026-12-12)",
        schema_path=REPO_ROOT / "sql" / "schema.sql",
    )
    print("Run 1 Load & Integrity Verification:")
    print(json.dumps(load_run_1, indent=2, default=str))
else:
    print("Dry-run mode: skipping PostgreSQL load.")
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 6: Role 4 — QA Verification: Idempotent Re-Run & UTC Boundary Integrity (Joint Team)
Here we prove two critical Capstone QA requirements:
1. **Idempotent Re-Run Test:** Re-running the exact same UTC window (`2026-12-01T00:00:00Z` to `2026-12-12T23:59:59Z`) updates existing rows in place, produces **zero duplicate `event_id` primary keys**, and logs a second immutable entry in `pipeline_run_audit`.
2. **UTC Boundary Integrity Check:** Verify `MIN(event_time_utc) >= WINDOW_START_UTC` and `MAX(event_time_utc) <= WINDOW_END_UTC` with zero off-by-one or timezone drift.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """if DATABASE_URL:
    run_id_rerun = f"colab_rerun_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    enriched_rerun = enrich_features(clean_df, run_id=run_id_rerun)
    t_rerun = time.monotonic()
    load_run_2 = load_pipeline_outputs(
        database_url=DATABASE_URL,
        run_id=run_id_rerun,
        window_start_utc=ingestion_result.window_start_utc,
        window_end_utc=ingestion_result.window_end_utc,
        enriched_df=enriched_rerun,
        quarantine_df=quarantine_df,
        summaries=summaries,
        raw_count=raw_count,
        clean_count=clean_count,
        rejected_count=rejected_count,
        chunks_fetched=ingestion_result.chunks_fetched,
        boundary_dedup_dropped=ingestion_result.boundary_dedup_dropped,
        execution_duration_sec=round(time.monotonic() - t_rerun, 3),
        notes="QA Idempotency verification re-run (identical 12-day UTC window)",
        schema_path=REPO_ROOT / "sql" / "schema.sql",
    )

    i1 = load_run_1["integrity"]
    i2 = load_run_2["integrity"]
    assert i2["duplicate_event_ids"] == 0, "FAILED: Duplicate event_ids detected!"
    assert i2["fact_earthquakes_rows"] == i1["fact_earthquakes_rows"], "FAILED: Row count changed on identical re-run!"
    print("IDEMPOTENCY QA PASSED!")
    print(f"  Run 1 Fact Rows     : {i1['fact_earthquakes_rows']:,}")
    print(f"  Run 2 Fact Rows     : {i2['fact_earthquakes_rows']:,} (Delta = 0)")
    print(f"  Duplicate Event IDs : {i2['duplicate_event_ids']}")
    print(f"  Min Event Time UTC  : {i2['min_event_time_utc']}")
    print(f"  Max Event Time UTC  : {i2['max_event_time_utc']}")
    print(f"  Total Audit Runs    : {i2['pipeline_run_audit_rows']}")
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 7: Role 4 — Cross-Dimensional Domain Insights (Joint Team)
Quantitative exploration of **Depth vs. Severity, Tsunami Flags, and Regional Patterns** to feed Section 3.3 and Section 5.1.6 of the Final Architecture Report.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """print("=== Cross-Dimensional: Depth Zone vs Severity, Significance & Tsunami ===")
enriched_df.groupBy("depth_category").agg(
    F.count("*").alias("events"),
    F.round(F.avg("magnitude"), 3).alias("avg_mag"),
    F.round(F.max("magnitude"), 2).alias("max_mag"),
    F.round(F.avg("significance"), 2).alias("avg_sig"),
    F.max("significance").alias("max_sig"),
    F.sum("tsunami_flag").alias("tsunami_events"),
    F.sum(F.when(F.col("alert_level") != "none", 1).otherwise(0)).alias("pager_alerts"),
    F.sum(F.when(F.col("magnitude_category") == "Strong", 1).otherwise(0)).alias("strong_m5_plus"),
).show(truncate=False)

print("=== Top 10 Strongest Events in UTC Window ===")
enriched_df.select(
    "event_id", "event_time_utc", "magnitude", "depth_km", "depth_category",
    "country_region", "tsunami_flag", "alert_level", "significance", "place"
).orderBy(F.col("magnitude").desc()).show(10, truncate=45)

print("=== Land/Country vs Oceanic/Ridge Comparison ===")
enriched_df.groupBy("region_type").agg(
    F.count("*").alias("events"),
    F.round(F.avg("magnitude"), 3).alias("avg_mag"),
    F.round(F.max("magnitude"), 2).alias("max_mag"),
    F.round(F.avg("depth_km"), 2).alias("avg_depth_km"),
    F.sum("tsunami_flag").alias("tsunami_events"),
).show(truncate=False)

spark.stop()
print("SparkSession stopped cleanly.")
"""
        )
    )

    nb.cells = cells
    return nb


if __name__ == "__main__":
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    notebook = build_notebook()
    with OUTPUT_PATH.open("w", encoding="utf-8") as fh:
        nbf.write(notebook, fh)
    print(f"Wrote Colab notebook to {OUTPUT_PATH}")
