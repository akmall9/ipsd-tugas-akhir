"""Generator for the 100% self-contained Google Colab PySpark ETL Notebook.

Produces notebooks/FinalProject_IPSD_ETL.ipynb so it can be uploaded directly
to Google Colab (or opened via 'Open in Colab' from GitHub) and executed via
'Runtime -> Run all' with zero local file dependencies.
"""

from __future__ import annotations

from pathlib import Path

import nbformat as nbf

REPO_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_PATH = REPO_ROOT / "notebooks" / "FinalProject_IPSD_ETL.ipynb"
SCHEMA_SQL_TEXT = (REPO_ROOT / "sql" / "schema.sql").read_text(encoding="utf-8")


def build_notebook() -> nbf.NotebookNode:
    nb = nbf.v4.new_notebook()
    nb.metadata["kernelspec"] = {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3",
    }
    nb.metadata["language_info"] = {"name": "python", "version": "3.13"}
    nb.metadata["colab"] = {
        "provenance": [],
        "name": "FinalProject_IPSD_ETL.ipynb",
    }

    cells = []

    cells.append(
        nbf.v4.new_markdown_cell(
            """# Final Project IPDS: Time-Windowed Cloud Data Platform (Google Colab ETL)
**Course:** Infrastructure and Platforms Data Science (IPDS) — Lecturer: Reinal Ariyuda  
**Architecture:** `USGS Earthquake REST API (UTC Window)` → `PySpark (Google Colab)` → `Supabase PostgreSQL (IPv4 Session Pooler)` → `GitHub & Streamlit Community Cloud`

> **How to run in Google Colab:**
> 1. Click **Secrets (🔑)** in the left sidebar → Add a secret named `DATABASE_URL` containing your **Supabase IPv4 Session Pooler URI** (port `5432`) and toggle **Notebook access ON**.
> 2. Click **Runtime → Run all**. All dependencies (`pyspark`, `psycopg2-binary`, `requests`) install automatically and the notebook is **100% self-contained** (no extra files required).

### Team & Individual Role Attribution
| Member | NIM | GitHub Account | Primary Role | Notebook Sections |
| :--- | :--- | :--- | :--- | :--- |
| **Ahsanu Amal** | `L200240101` | `akmall9` | **Role 1:** Ingestion & Time-Window Engineer | Sections 1–2 (Config, UTC Chunking, Adaptive Bisection, Resilient API Extraction & JSON Flattening) |
| **Muhammad Naufal Santoso** | `L200240263` | `l200240263-cell` | **Role 2:** Spark & Warehouse Engineer | Sections 3–5 (Explicit Spark Schema, Quality Gate Quarantine, Feature Engineering, Aggregations, DDL & Idempotent UPSERT) |
| **Alfin Ditya Mu’izz** | `L200240088` | `l200240088-creator` | **Role 3:** Dashboard & Cloud Deployment Engineer | Section 6 (`app.py`, Streamlit Secrets, Filter QA) & Cloud Deployment |
| **All Members** | All | All | **Role 4:** Architecture, QA & Reporting Lead | Sections 6–7 (Idempotency Re-Run QA, UTC Boundary Checks, Deep Domain Analytics & Final Report) |
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 1: Colab Environment Setup & Secure Secret Loading
Automatically installs missing packages in Google Colab and loads `DATABASE_URL` securely from **Colab Secrets** (`google.colab.userdata`) with environment variable fallback for local testing.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """import importlib
import subprocess
import sys

# Auto-install packages when running in a fresh Google Colab runtime
for pkg, import_name in [
    ("pyspark", "pyspark"),
    ("psycopg2-binary", "psycopg2"),
    ("requests", "requests"),
    ("pandas", "pandas"),
]:
    if importlib.util.find_spec(import_name) is None:
        print(f"Installing {pkg}...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])

import json
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import requests
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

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

# Explicit UTC Time Window Parameters (12 full UTC days — no fixed limit=N shortcut)
WINDOW_START_UTC = os.getenv("WINDOW_START_UTC", "2026-12-01T00:00:00Z")
WINDOW_END_UTC = os.getenv("WINDOW_END_UTC", "2026-12-12T23:59:59Z")
CHUNK_HOURS = int(os.getenv("CHUNK_HOURS", "24"))
USGS_API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
SAFE_SUBWINDOW_THRESHOLD = 15_000

print(f"Target UTC Window : {WINDOW_START_UTC} -> {WINDOW_END_UTC} (chunk={CHUNK_HOURS}h)")
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 2: Role 1 — UTC Time-Windowed USGS API Ingestion (Kemal — `akmall9`)
Self-contained UTC-windowed extraction engine implementing:
1. Strict ISO-8601 UTC parsing (`parse_utc_iso8601` rejects naive timestamps).
2. Contiguous 24-hour UTC chunk slicing + recursive sub-window bisection if volume nears USGS's 20,000-event ceiling.
3. Exponential backoff retries for HTTP `429`/`5xx` and transient timeouts.
4. Seam deduplication across chunk boundaries (zero off-by-one millisecond loss, zero duplicate `event_id`).
5. Defensive GeoJSON flattening & Python scalar type normalization prior to Spark ingestion.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """@dataclass
class ChunkLog:
    chunk_start_utc: str
    chunk_end_utc: str
    feature_count: int
    status_code: int
    elapsed_sec: float
    bisected: bool = False


def parse_utc_iso8601(ts_str: str) -> datetime:
    normalized = ts_str.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        raise ValueError(f"Naive timestamp '{ts_str}' rejected; use explicit UTC ('Z').")
    return dt.astimezone(timezone.utc)


def format_utc_iso8601(dt: datetime) -> str:
    utc_dt = dt.astimezone(timezone.utc)
    if utc_dt.microsecond:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc_dt.microsecond // 1000:03d}Z"
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_utc_chunks(start_utc: datetime, end_utc: datetime, chunk_hours: int = 24):
    delta = timedelta(hours=chunk_hours)
    chunks, cursor = [], start_utc
    while cursor < end_utc:
        nxt = min(cursor + delta, end_utc)
        chunks.append((cursor, nxt))
        cursor = nxt
    return chunks


def _to_float(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _to_int(v):
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _to_str(v):
    if v is None:
        return None
    s = str(v).strip()
    return s if s else None


def flatten_usgs_feature(feature: dict[str, Any], ingested_at_utc: str) -> dict[str, Any]:
    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    return {
        "event_id": _to_str(feature.get("id")),
        "event_time_ms": _to_int(props.get("time")),
        "updated_time_ms": _to_int(props.get("updated")),
        "magnitude": _to_float(props.get("mag")),
        "mag_type": _to_str(props.get("magType")),
        "place": _to_str(props.get("place")),
        "longitude": _to_float(coords[0]) if len(coords) > 0 else None,
        "latitude": _to_float(coords[1]) if len(coords) > 1 else None,
        "depth_km": _to_float(coords[2]) if len(coords) > 2 else None,
        "event_type": _to_str(props.get("type")),
        "status": _to_str(props.get("status")),
        "tsunami_flag": _to_int(props.get("tsunami")),
        "significance": _to_int(props.get("sig")),
        "alert_level": _to_str(props.get("alert")),
        "felt_reports": _to_int(props.get("felt")),
        "cdi": _to_float(props.get("cdi")),
        "mmi": _to_float(props.get("mmi")),
        "nst": _to_int(props.get("nst")),
        "dmin": _to_float(props.get("dmin")),
        "rms": _to_float(props.get("rms")),
        "gap": _to_float(props.get("gap")),
        "net": _to_str(props.get("net")),
        "url": _to_str(props.get("url")),
        "detail_url": _to_str(props.get("detail")),
        "ingested_at_utc": ingested_at_utc,
    }


def fetch_chunk_adaptive(session, start_dt, end_dt, logs, depth=4):
    params = {
        "format": "geojson",
        "starttime": format_utc_iso8601(start_dt),
        "endtime": format_utc_iso8601(end_dt),
        "orderby": "time-asc",
    }
    for attempt in range(1, 5):
        t0 = time.monotonic()
        resp = session.get(USGS_API_URL, params=params, timeout=30)
        elapsed = round(time.monotonic() - t0, 3)
        if resp.status_code == 200:
            feats = (resp.json() or {}).get("features") or []
            needs_bisect = len(feats) >= SAFE_SUBWINDOW_THRESHOLD and depth > 0
            logs.append(ChunkLog(params["starttime"], params["endtime"], len(feats), 200, elapsed, needs_bisect))
            if not needs_bisect:
                return feats
            break
        if resp.status_code == 400 and "exceeds search limit" in resp.text.lower() and depth > 0:
            logs.append(ChunkLog(params["starttime"], params["endtime"], -1, 400, elapsed, True))
            break
        if resp.status_code in (429, 500, 502, 503, 504) and attempt < 4:
            time.sleep(1.5 * (2 ** (attempt - 1)))
            continue
        resp.raise_for_status()

    mid = start_dt + (end_dt - start_dt) / 2
    return fetch_chunk_adaptive(session, start_dt, mid, logs, depth - 1) + fetch_chunk_adaptive(
        session, mid, end_dt, logs, depth - 1
    )


t_ingest = time.monotonic()
start_dt = parse_utc_iso8601(WINDOW_START_UTC)
end_dt = parse_utc_iso8601(WINDOW_END_UTC)
ingested_at_utc = format_utc_iso8601(datetime.now(timezone.utc))

chunk_logs: list[ChunkLog] = []
raw_features: list[dict[str, Any]] = []
with requests.Session() as http:
    http.headers["User-Agent"] = "IPDS-TimeWindowed-Cloud-Data-Platform/1.0"
    for c_start, c_end in generate_utc_chunks(start_dt, end_dt, CHUNK_HOURS):
        raw_features.extend(fetch_chunk_adaptive(http, c_start, c_end, chunk_logs))

seen_ids, normalized_records, boundary_dedup_dropped = set(), [], 0
for feat in raw_features:
    row = flatten_usgs_feature(feat, ingested_at_utc)
    if row["event_id"] is not None:
        if row["event_id"] in seen_ids:
            boundary_dedup_dropped += 1
            continue
        seen_ids.add(row["event_id"])
    normalized_records.append(row)

ingest_elapsed_sec = round(time.monotonic() - t_ingest, 3)
print(f"Window Start (UTC)       : {format_utc_iso8601(start_dt)}")
print(f"Window End (UTC)         : {format_utc_iso8601(end_dt)}")
print(f"UTC Chunks Fetched       : {len(chunk_logs)}")
print(f"Raw Features (pre-dedup) : {len(raw_features):,}")
print(f"Boundary Seam Deduped    : {boundary_dedup_dropped:,}")
print(f"Normalized Records Ready : {len(normalized_records):,}")
print(f"Ingestion Elapsed (sec)  : {ingest_elapsed_sec:.2f}s")

pd.DataFrame([c.__dict__ for c in chunk_logs])
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 3: Role 2 — PySpark Explicit Schema, Quality Gate & Quarantine (Naufal — `l200240263-cell`)
- Pins `spark.sql.session.timeZone = UTC` to eliminate timezone shift bugs.
- Enforces `RAW_EARTHQUAKE_SCHEMA` explicitly.
- Separates valid records from quarantined records across 5 explicit rules (`MISSING_EVENT_ID`, `INVALID_COORDINATES`, `INVALID_MAGNITUDE`, `INVALID_DEPTH`, `OUT_OF_UTC_WINDOW`).
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """RAW_EARTHQUAKE_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time_ms", LongType(), True),
    StructField("updated_time_ms", LongType(), True),
    StructField("magnitude", DoubleType(), True),
    StructField("mag_type", StringType(), True),
    StructField("place", StringType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("depth_km", DoubleType(), True),
    StructField("event_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("tsunami_flag", IntegerType(), True),
    StructField("significance", IntegerType(), True),
    StructField("alert_level", StringType(), True),
    StructField("felt_reports", IntegerType(), True),
    StructField("cdi", DoubleType(), True),
    StructField("mmi", DoubleType(), True),
    StructField("nst", IntegerType(), True),
    StructField("dmin", DoubleType(), True),
    StructField("rms", DoubleType(), True),
    StructField("gap", DoubleType(), True),
    StructField("net", StringType(), True),
    StructField("url", StringType(), True),
    StructField("detail_url", StringType(), True),
    StructField("ingested_at_utc", StringType(), True),
])

t_etl_start = time.monotonic()
run_id = f"colab_run_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"

spark = (
    SparkSession.builder.appName("IPDS_Colab_Earthquake_ETL")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "2")
    .config("spark.driver.memory", "1g")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw_df = spark.createDataFrame(normalized_records, schema=RAW_EARTHQUAKE_SCHEMA)
print("Enforced Raw Spark Schema:")
raw_df.printSchema()

# Quantify attribute null rates for Report Section 3.2
raw_count = raw_df.count()
null_profile = []
for col_name in ["event_id", "magnitude", "depth_km", "latitude", "longitude", "place", "alert_level", "felt_reports", "cdi", "mmi", "nst", "dmin", "gap"]:
    n_null = raw_df.filter(F.col(col_name).isNull()).count()
    null_profile.append({"attribute": col_name, "null_count": n_null, "null_pct": round(n_null / raw_count * 100.0, 2)})
print("\\nRaw API Attribute Null Profile:")
print(pd.DataFrame(null_profile).sort_values("null_pct", ascending=False).to_string(index=False))

# Apply 5-Rule Data Quality Gate
start_ts = F.to_timestamp(F.lit(WINDOW_START_UTC))
end_ts = F.to_timestamp(F.lit(WINDOW_END_UTC))

staged = raw_df.withColumn(
    "event_time_utc",
    F.when(F.col("event_time_ms").isNotNull(), (F.col("event_time_ms") / F.lit(1000.0)).cast("timestamp")),
).withColumn(
    "updated_time_utc",
    F.when(F.col("updated_time_ms").isNotNull(), (F.col("updated_time_ms") / F.lit(1000.0)).cast("timestamp")),
)

rejection_reasons_col = F.concat_ws(
    "|",
    F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), F.lit("MISSING_EVENT_ID")),
    F.when(
        F.col("latitude").isNull() | F.col("longitude").isNull()
        | (F.col("latitude") < -90.0) | (F.col("latitude") > 90.0)
        | (F.col("longitude") < -180.0) | (F.col("longitude") > 180.0),
        F.lit("INVALID_COORDINATES"),
    ),
    F.when(F.col("magnitude").isNull() | (F.col("magnitude") < 0.0), F.lit("INVALID_MAGNITUDE")),
    F.when(F.col("depth_km").isNull() | (F.col("depth_km") < 0.0), F.lit("INVALID_DEPTH")),
    F.when(
        F.col("event_time_utc").isNull()
        | (F.col("event_time_utc") < start_ts)
        | (F.col("event_time_utc") > end_ts),
        F.lit("OUT_OF_UTC_WINDOW"),
    ),
)

evaluated = staged.withColumn("rejection_reasons", rejection_reasons_col)

quarantine_df = evaluated.filter(F.length("rejection_reasons") > 0).select(
    "event_id", "event_time_ms", "magnitude", "depth_km",
    "latitude", "longitude", "place", "event_type", "rejection_reasons",
    F.to_timestamp("ingested_at_utc").alias("ingested_at_utc"),
).cache()

dedup_win = Window.partitionBy("event_id").orderBy(
    F.col("updated_time_utc").desc_nulls_last(), F.col("event_time_utc").desc_nulls_last()
)
clean_df = (
    evaluated.filter(F.length("rejection_reasons") == 0)
    .withColumn("_rn", F.row_number().over(dedup_win))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "rejection_reasons")
)

clean_count = clean_df.count()
rejected_count = quarantine_df.count()
q_breakdown = (
    quarantine_df.select(F.explode(F.split("rejection_reasons", r"\\|")).alias("rule"))
    .groupBy("rule").count().orderBy(F.col("count").desc()).collect()
)

print(f"\\nQuality Gate Summary (run_id={run_id}):")
print(f"  Raw Records         : {raw_count:,}")
print(f"  Clean Valid Records : {clean_count:,} ({clean_count / raw_count * 100:.2f}%)")
print(f"  Quarantined Records : {rejected_count:,} ({rejected_count / raw_count * 100:.2f}%)")
print("  Breakdown by Rule   :", [{"rule": r["rule"], "count": int(r["count"])} for r in q_breakdown])

quarantine_df.select("event_id", "magnitude", "depth_km", "place", "rejection_reasons").show(10, truncate=45)
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 4: Role 2 — Multi-Dimensional Feature Engineering & Aggregations (Naufal)
Enriches valid records using pure Spark SQL Catalyst expressions (magnitude tiers, depth zones, UTC temporal dimensions, normalized country/region geography) and computes all 5 pre-aggregated warehouse summary DataFrames.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """US_STATE_MAP = {
    "AK": "Alaska, USA", "AL": "Alabama, USA", "AR": "Arkansas, USA", "AZ": "Arizona, USA",
    "CA": "California, USA", "CO": "Colorado, USA", "CT": "Connecticut, USA", "DE": "Delaware, USA",
    "FL": "Florida, USA", "GA": "Georgia, USA", "HI": "Hawaii, USA", "IA": "Iowa, USA",
    "ID": "Idaho, USA", "IL": "Illinois, USA", "IN": "Indiana, USA", "KS": "Kansas, USA",
    "KY": "Kentucky, USA", "LA": "Louisiana, USA", "MA": "Massachusetts, USA", "MD": "Maryland, USA",
    "ME": "Maine, USA", "MI": "Michigan, USA", "MN": "Minnesota, USA", "MO": "Missouri, USA",
    "MS": "Mississippi, USA", "MT": "Montana, USA", "NC": "North Carolina, USA", "ND": "North Dakota, USA",
    "NE": "Nebraska, USA", "NH": "New Hampshire, USA", "NJ": "New Jersey, USA", "NM": "New Mexico, USA",
    "NV": "Nevada, USA", "NY": "New York, USA", "OH": "Ohio, USA", "OK": "Oklahoma, USA",
    "OR": "Oregon, USA", "PA": "Pennsylvania, USA", "PR": "Puerto Rico", "RI": "Rhode Island, USA",
    "SC": "South Carolina, USA", "SD": "South Dakota, USA", "TN": "Tennessee, USA", "TX": "Texas, USA",
    "UT": "Utah, USA", "VA": "Virginia, USA", "VI": "U.S. Virgin Islands", "VT": "Vermont, USA",
    "WA": "Washington, USA", "WI": "Wisconsin, USA", "WV": "West Virginia, USA", "WY": "Wyoming, USA",
    "Alaska": "Alaska, USA", "California": "California, USA", "Hawaii": "Hawaii, USA",
    "Nevada": "Nevada, USA", "Oklahoma": "Oklahoma, USA", "Texas": "Texas, USA",
    "Utah": "Utah, USA", "Washington": "Washington, USA", "Oregon": "Oregon, USA",
    "Idaho": "Idaho, USA", "Montana": "Montana, USA", "Wyoming": "Wyoming, USA",
    "New Mexico": "New Mexico, USA", "Arizona": "Arizona, USA", "Colorado": "Colorado, USA",
    "Kansas": "Kansas, USA", "Missouri": "Missouri, USA", "Tennessee": "Tennessee, USA",
    "South Carolina": "South Carolina, USA", "New Jersey": "New Jersey, USA", "New York": "New York, USA",
    "B.C., MX": "Baja California, Mexico", "MX": "Mexico",
}


def enrich_features(df: DataFrame, run_id_val: str) -> DataFrame:
    place_clean = F.trim(F.col("place"))
    raw_suffix = F.when(
        place_clean.isNotNull() & (place_clean != ""),
        F.when(F.instr(place_clean, ",") > 0, F.trim(F.element_at(F.split(place_clean, ","), -1))).otherwise(place_clean),
    )
    cleaned_suffix = F.trim(
        F.regexp_replace(
            raw_suffix,
            r"(?i)^(north|south|east|west|central|northern|southern|eastern|western|off the coast of|near the coast of|region of)\\s+",
            "",
        )
    )
    map_pairs = [x for k, v in US_STATE_MAP.items() for x in (F.lit(k), F.lit(v))]
    state_lookup = F.create_map(*map_pairs)
    coord_fallback = (
        F.when(F.col("latitude") > 66.5, F.lit("Arctic Ocean"))
        .when(F.col("latitude") < -60.0, F.lit("Southern Ocean"))
        .when((F.col("longitude") >= 20.0) & (F.col("longitude") <= 120.0) & (F.col("latitude") <= 30.0), F.lit("Indian Ocean"))
        .when((F.col("longitude") >= -70.0) & (F.col("longitude") <= 20.0), F.lit("Atlantic Ocean"))
        .otherwise(F.lit("Pacific Ocean"))
    )
    region_col = F.coalesce(state_lookup[raw_suffix], state_lookup[cleaned_suffix], F.when(F.length(raw_suffix) > 0, raw_suffix), coord_fallback)

    return (
        df.withColumn(
            "magnitude_category",
            F.when(F.col("magnitude") < 3.0, F.lit("Minor"))
            .when(F.col("magnitude") < 4.0, F.lit("Light"))
            .when(F.col("magnitude") < 5.0, F.lit("Moderate"))
            .otherwise(F.lit("Strong")),
        )
        .withColumn(
            "depth_category",
            F.when(F.col("depth_km") < 70.0, F.lit("Shallow"))
            .when(F.col("depth_km") <= 300.0, F.lit("Intermediate"))
            .otherwise(F.lit("Deep")),
        )
        .withColumn("event_date_utc", F.to_date("event_time_utc"))
        .withColumn("event_hour_utc", F.hour("event_time_utc"))
        .withColumn("day_of_week", F.date_format("event_time_utc", "EEEE"))
        .withColumn("day_of_week_num", F.dayofweek("event_time_utc"))
        .withColumn("country_region", region_col)
        .withColumn(
            "region_type",
            F.when(
                F.lower("country_region").rlike(r"(ridge|trench|rise|ocean|sea|basin|fracture|strait|gulf|channel|passage|bank|seamount)"),
                F.lit("Oceanic/Ridge"),
            ).otherwise(F.lit("Land/Country")),
        )
        .withColumn("tsunami_flag", F.when(F.col("tsunami_flag") == 1, F.lit(1)).otherwise(F.lit(0)))
        .withColumn("alert_level", F.coalesce(F.lower(F.trim("alert_level")), F.lit("none")))
        .withColumn("event_type", F.coalesce(F.lower(F.trim("event_type")), F.lit("unknown")))
        .withColumn("last_run_id", F.lit(run_id_val))
        .withColumn("ingested_at_utc", F.to_timestamp("ingested_at_utc"))
    )


enriched_df = enrich_features(clean_df, run_id).cache()

agg_magnitude = (
    enriched_df.groupBy("magnitude_category").agg(
        F.count("*").cast("int").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.round(F.max("magnitude"), 3).alias("max_magnitude"),
        F.round(F.min("magnitude"), 3).alias("min_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
        F.round(F.avg("significance"), 2).alias("avg_significance"),
    )
    .withColumn("sort_order", F.when(F.col("magnitude_category") == "Minor", 1).when(F.col("magnitude_category") == "Light", 2).when(F.col("magnitude_category") == "Moderate", 3).otherwise(4))
    .orderBy("sort_order")
)

agg_depth = (
    enriched_df.groupBy("depth_category").agg(
        F.count("*").cast("int").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.round(F.max("magnitude"), 3).alias("max_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        F.round(F.min("depth_km"), 3).alias("min_depth_km"),
        F.round(F.max("depth_km"), 3).alias("max_depth_km"),
        F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
        F.round(F.avg("significance"), 2).alias("avg_significance"),
    )
    .withColumn("sort_order", F.when(F.col("depth_category") == "Shallow", 1).when(F.col("depth_category") == "Intermediate", 2).otherwise(3))
    .orderBy("sort_order")
)

agg_daily = (
    enriched_df.groupBy("event_date_utc", "day_of_week").agg(
        F.count("*").cast("int").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.round(F.max("magnitude"), 3).alias("max_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        F.sum(F.when(F.col("magnitude_category") == "Strong", 1).otherwise(0)).cast("int").alias("strong_event_count"),
        F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
    )
    .orderBy("event_date_utc")
)

agg_hourly = (
    enriched_df.groupBy("event_hour_utc").agg(
        F.count("*").cast("int").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.round(F.max("magnitude"), 3).alias("max_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
    )
    .orderBy("event_hour_utc")
)

agg_geography = (
    enriched_df.groupBy("country_region", "region_type").agg(
        F.count("*").cast("int").alias("event_count"),
        F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
        F.round(F.max("magnitude"), 3).alias("max_magnitude"),
        F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        F.sum(F.when(F.col("depth_category") == "Shallow", 1).otherwise(0)).cast("int").alias("shallow_event_count"),
        F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
        F.round(F.avg("significance"), 2).alias("avg_significance"),
    )
    .orderBy(F.col("event_count").desc())
)

print("=== Summary 1: Magnitude Category ===")
agg_magnitude.show(truncate=False)
print("=== Summary 2: Depth Category ===")
agg_depth.show(truncate=False)
print("=== Summary 3: Daily UTC Trend ===")
agg_daily.show(20, truncate=False)
print("=== Summary 4: Top 15 Affected Countries / Regions ===")
agg_geography.show(15, truncate=False)
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 5: Role 2 — Idempotent Supabase PostgreSQL Load & Audit Logging (Naufal)
Applies the full PostgreSQL DDL (`CREATE TABLE IF NOT EXISTS`), serializes Spark UTC timestamps directly to canonical ISO-8601 `'...Z'` strings (zero host timezone drift), runs batched `ON CONFLICT (event_id) DO UPDATE` UPSERTs, persists quarantined rows and summary tables, and logs run metadata to `pipeline_run_audit`.
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            f'''SCHEMA_SQL = """{SCHEMA_SQL_TEXT}"""

FACT_COLS = [
    "event_id", "event_time_utc", "updated_time_utc", "event_date_utc", "event_hour_utc",
    "day_of_week", "day_of_week_num", "magnitude", "mag_type", "magnitude_category",
    "depth_km", "depth_category", "latitude", "longitude", "place", "country_region",
    "region_type", "event_type", "status", "tsunami_flag", "significance", "alert_level",
    "felt_reports", "cdi", "mmi", "nst", "dmin", "rms", "gap", "net", "url", "last_run_id",
    "ingested_at_utc",
]


def df_to_utc_tuples(df: DataFrame, cols: list[str]):
    schema_map = {{f.name: f.dataType for f in df.schema.fields}}
    exprs = [
        F.date_format(F.col(c), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(c)
        if isinstance(schema_map.get(c), TimestampType)
        else F.col(c)
        for c in cols
    ]
    return [tuple(r[c] for c in cols) for r in df.select(*exprs).collect()]


def load_to_warehouse(db_url: str, run_id_val: str, fact_df: DataFrame, q_df: DataFrame, duration_sec: float, note: str):
    kwargs = {{"connect_timeout": 15, "options": "-c timezone=UTC"}}
    if "supabase.com" in db_url and "sslmode=" not in db_url:
        kwargs["sslmode"] = "require"
    conn = psycopg2.connect(db_url, **kwargs)
    try:
        with conn.cursor() as cur:
            cur.execute(SCHEMA_SQL)

            fact_tuples = df_to_utc_tuples(fact_df, FACT_COLS)
            upd = ", ".join(f"{{c}} = EXCLUDED.{{c}}" for c in FACT_COLS if c != "event_id") + ", updated_at_utc = NOW()"
            execute_values(cur, f"INSERT INTO fact_earthquakes ({{', '.join(FACT_COLS)}}) VALUES %s ON CONFLICT (event_id) DO UPDATE SET {{upd}}", fact_tuples, page_size=500)

            q_cols = ["event_id", "event_time_ms", "magnitude", "depth_km", "latitude", "longitude", "place", "event_type", "rejection_reasons", "ingested_at_utc"]
            q_tuples = [(run_id_val, *row) for row in df_to_utc_tuples(q_df, q_cols)]
            if q_tuples:
                execute_values(cur, "INSERT INTO quarantine_earthquakes (run_id, event_id, event_time_ms, magnitude, depth_km, latitude, longitude, place, event_type, rejection_reasons, ingested_at_utc) VALUES %s", q_tuples, page_size=500)

            execute_values(cur, "INSERT INTO agg_magnitude_summary (magnitude_category, sort_order, event_count, avg_magnitude, max_magnitude, min_magnitude, avg_depth_km, tsunami_count, avg_significance) VALUES %s ON CONFLICT (magnitude_category) DO UPDATE SET sort_order=EXCLUDED.sort_order, event_count=EXCLUDED.event_count, avg_magnitude=EXCLUDED.avg_magnitude, max_magnitude=EXCLUDED.max_magnitude, min_magnitude=EXCLUDED.min_magnitude, avg_depth_km=EXCLUDED.avg_depth_km, tsunami_count=EXCLUDED.tsunami_count, avg_significance=EXCLUDED.avg_significance, updated_at_utc=NOW()", df_to_utc_tuples(agg_magnitude, ["magnitude_category", "sort_order", "event_count", "avg_magnitude", "max_magnitude", "min_magnitude", "avg_depth_km", "tsunami_count", "avg_significance"]))
            execute_values(cur, "INSERT INTO agg_depth_summary (depth_category, sort_order, event_count, avg_magnitude, max_magnitude, avg_depth_km, min_depth_km, max_depth_km, tsunami_count, avg_significance) VALUES %s ON CONFLICT (depth_category) DO UPDATE SET sort_order=EXCLUDED.sort_order, event_count=EXCLUDED.event_count, avg_magnitude=EXCLUDED.avg_magnitude, max_magnitude=EXCLUDED.max_magnitude, avg_depth_km=EXCLUDED.avg_depth_km, min_depth_km=EXCLUDED.min_depth_km, max_depth_km=EXCLUDED.max_depth_km, tsunami_count=EXCLUDED.tsunami_count, avg_significance=EXCLUDED.avg_significance, updated_at_utc=NOW()", df_to_utc_tuples(agg_depth, ["depth_category", "sort_order", "event_count", "avg_magnitude", "max_magnitude", "avg_depth_km", "min_depth_km", "max_depth_km", "tsunami_count", "avg_significance"]))
            execute_values(cur, "INSERT INTO agg_temporal_daily (event_date_utc, day_of_week, event_count, avg_magnitude, max_magnitude, avg_depth_km, strong_event_count, tsunami_count) VALUES %s ON CONFLICT (event_date_utc) DO UPDATE SET day_of_week=EXCLUDED.day_of_week, event_count=EXCLUDED.event_count, avg_magnitude=EXCLUDED.avg_magnitude, max_magnitude=EXCLUDED.max_magnitude, avg_depth_km=EXCLUDED.avg_depth_km, strong_event_count=EXCLUDED.strong_event_count, tsunami_count=EXCLUDED.tsunami_count, updated_at_utc=NOW()", df_to_utc_tuples(agg_daily, ["event_date_utc", "day_of_week", "event_count", "avg_magnitude", "max_magnitude", "avg_depth_km", "strong_event_count", "tsunami_count"]))
            execute_values(cur, "INSERT INTO agg_temporal_hourly (event_hour_utc, event_count, avg_magnitude, max_magnitude, avg_depth_km) VALUES %s ON CONFLICT (event_hour_utc) DO UPDATE SET event_count=EXCLUDED.event_count, avg_magnitude=EXCLUDED.avg_magnitude, max_magnitude=EXCLUDED.max_magnitude, avg_depth_km=EXCLUDED.avg_depth_km, updated_at_utc=NOW()", df_to_utc_tuples(agg_hourly, ["event_hour_utc", "event_count", "avg_magnitude", "max_magnitude", "avg_depth_km"]))
            execute_values(cur, "INSERT INTO agg_geography_summary (country_region, region_type, event_count, avg_magnitude, max_magnitude, avg_depth_km, shallow_event_count, tsunami_count, avg_significance) VALUES %s ON CONFLICT (country_region) DO UPDATE SET region_type=EXCLUDED.region_type, event_count=EXCLUDED.event_count, avg_magnitude=EXCLUDED.avg_magnitude, max_magnitude=EXCLUDED.max_magnitude, avg_depth_km=EXCLUDED.avg_depth_km, shallow_event_count=EXCLUDED.shallow_event_count, tsunami_count=EXCLUDED.tsunami_count, avg_significance=EXCLUDED.avg_significance, updated_at_utc=NOW()", df_to_utc_tuples(agg_geography, ["country_region", "region_type", "event_count", "avg_magnitude", "max_magnitude", "avg_depth_km", "shallow_event_count", "tsunami_count", "avg_significance"]))

            cur.execute(
                "INSERT INTO pipeline_run_audit (run_id, window_start_utc, window_end_utc, raw_count, clean_count, rejected_count, loaded_count, chunks_fetched, boundary_dedup_dropped, execution_duration_sec, status, notes) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'SUCCESS',%s)",
                (run_id_val, WINDOW_START_UTC, WINDOW_END_UTC, raw_count, clean_count, rejected_count, len(fact_tuples), len(chunk_logs), boundary_dedup_dropped, round(duration_sec, 3), note),
            )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    COUNT(*) AS fact_rows,
                    COUNT(DISTINCT event_id) AS distinct_ids,
                    COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_ids,
                    TO_CHAR(MIN(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS min_utc,
                    TO_CHAR(MAX(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS max_utc,
                    (SELECT COUNT(*) FROM pipeline_run_audit) AS audit_runs
                FROM fact_earthquakes
            """)
            r = cur.fetchone()
            return {{
                "fact_earthquakes_rows": r[0],
                "distinct_event_ids": r[1],
                "duplicate_event_ids": r[2],
                "min_event_time_utc": r[3],
                "max_event_time_utc": r[4],
                "pipeline_run_audit_rows": r[5],
            }}
    finally:
        conn.close()


if DATABASE_URL:
    elapsed_run1 = round(time.monotonic() - t_etl_start + ingest_elapsed_sec, 3)
    integrity_run1 = load_to_warehouse(
        DATABASE_URL, run_id, enriched_df, quarantine_df, elapsed_run1,
        "Initial 12-day UTC window load (2026-12-01 to 2026-12-12)"
    )
    print("Run 1 Verification:", json.dumps(integrity_run1, indent=2))
else:
    print("Dry-run mode: configure DATABASE_URL in Colab Secrets to write to Supabase.")
'''
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 6: Role 4 — QA Verification: Idempotent Re-Run & UTC Boundary Integrity (Joint Team)
Re-runs the exact same 12-day UTC window to prove:
- **0 duplicate `event_id` primary keys**
- **Identical `fact_earthquakes` row count**
- **Strict UTC boundaries** (`MIN >= 2026-12-01T00:00:00Z` and `MAX <= 2026-12-12T23:59:59Z`)
"""
        )
    )

    cells.append(
        nbf.v4.new_code_cell(
            """if DATABASE_URL:
    run_id_rerun = f"colab_rerun_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    t_rr = time.monotonic()
    enriched_rerun = enrich_features(clean_df, run_id_rerun)
    integrity_run2 = load_to_warehouse(
        DATABASE_URL, run_id_rerun, enriched_rerun, quarantine_df, round(time.monotonic() - t_rr, 3),
        "QA Idempotency verification re-run (identical 12-day UTC window)"
    )

    assert integrity_run2["duplicate_event_ids"] == 0, "FAILED: Duplicate event_ids detected!"
    assert integrity_run2["fact_earthquakes_rows"] == integrity_run1["fact_earthquakes_rows"], "FAILED: Row count drifted on re-run!"
    print("IDEMPOTENCY QA PASSED!")
    print(json.dumps(integrity_run2, indent=2))
"""
        )
    )

    cells.append(
        nbf.v4.new_markdown_cell(
            """## Section 7: Role 4 — Cross-Dimensional Domain Insights (Joint Team)
Explores relationships across **Depth Zone, Magnitude, Significance, Tsunami Flags, and Geography**.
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
    print(f"Wrote 100% self-contained Colab notebook to {OUTPUT_PATH}")
