"""Idempotent PostgreSQL / Supabase Session Pooler Warehouse Loader.

Authored by: Naufal (l200240263-cell / L200240263) - Role 2: Spark & Warehouse Engineer

Key guarantees:
- Works seamlessly with Supabase IPv4 Session Pooler (port 5432, sslmode=require)
  and local PostgreSQL for development/QA.
- Batched `execute_values` UPSERT (`INSERT ... ON CONFLICT (event_id) DO UPDATE`)
  guarantees zero duplicate primary keys across identical or overlapping window re-runs.
- Persists quarantine records and run-audit telemetry on every execution.
- Rebuilds/upserts summary tables atomically within the same transaction.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "sql" / "schema.sql"


def get_connection(database_url: str):
    """Open a PostgreSQL connection pinned to UTC, compatible with Supabase IPv4 Session Pooler."""
    if not database_url:
        raise ValueError("DATABASE_URL is required to connect to PostgreSQL/Supabase.")
    kwargs: dict[str, Any] = {"connect_timeout": 15, "options": "-c timezone=UTC"}
    if "supabase.com" in database_url and "sslmode=" not in database_url:
        kwargs["sslmode"] = "require"
    return psycopg2.connect(database_url, **kwargs)


def apply_schema(conn, schema_path: Path = DEFAULT_SCHEMA_PATH) -> None:
    """Apply idempotent DDL statements from sql/schema.sql."""
    sql_text = Path(schema_path).read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql_text)
    conn.commit()


def _df_to_tuples(df: DataFrame, columns: list[str]) -> list[tuple[Any, ...]]:
    """Collect a Spark DataFrame as clean Python tuples for psycopg2 batching.

    Timestamp columns are serialized directly to ISO-8601 UTC strings ('...Z')
    inside Spark (whose session timezone is pinned to UTC) before .collect(),
    eliminating Python/OS local-timezone drift (e.g. WIB +07:00) completely.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import TimestampType

    select_exprs = []
    schema_map = {field.name: field.dataType for field in df.schema.fields}
    for c in columns:
        if isinstance(schema_map.get(c), TimestampType):
            select_exprs.append(
                F.date_format(F.col(c), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(c)
            )
        else:
            select_exprs.append(F.col(c))

    rows = df.select(*select_exprs).collect()
    return [tuple(r[c] for c in columns) for r in rows]


FACT_COLUMNS = [
    "event_id",
    "event_time_utc",
    "updated_time_utc",
    "event_date_utc",
    "event_hour_utc",
    "day_of_week",
    "day_of_week_num",
    "magnitude",
    "mag_type",
    "magnitude_category",
    "depth_km",
    "depth_category",
    "latitude",
    "longitude",
    "place",
    "country_region",
    "region_type",
    "event_type",
    "status",
    "tsunami_flag",
    "significance",
    "alert_level",
    "felt_reports",
    "cdi",
    "mmi",
    "nst",
    "dmin",
    "rms",
    "gap",
    "net",
    "url",
    "last_run_id",
    "ingested_at_utc",
]

QUARANTINE_COLUMNS = [
    "event_id",
    "event_time_ms",
    "magnitude",
    "depth_km",
    "latitude",
    "longitude",
    "place",
    "event_type",
    "rejection_reasons",
    "ingested_at_utc",
]


def upsert_fact_earthquakes(conn, enriched_df: DataFrame, page_size: int = 500) -> int:
    """Idempotently UPSERT clean earthquake records keyed by event_id."""
    tuples = _df_to_tuples(enriched_df, FACT_COLUMNS)
    if not tuples:
        return 0

    col_list = ", ".join(FACT_COLUMNS)
    update_cols = [c for c in FACT_COLUMNS if c != "event_id"]
    update_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols) + ", updated_at_utc = NOW()"

    sql = f"""
        INSERT INTO fact_earthquakes ({col_list})
        VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET
            {update_clause}
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, tuples, page_size=page_size)
    return len(tuples)


def insert_quarantine_records(
    conn, quarantine_df: DataFrame, run_id: str, page_size: int = 500
) -> int:
    """Persist rejected records for this run into quarantine_earthquakes."""
    base_tuples = _df_to_tuples(quarantine_df, QUARANTINE_COLUMNS)
    if not base_tuples:
        return 0

    tuples = [(run_id, *row) for row in base_tuples]
    sql = """
        INSERT INTO quarantine_earthquakes (
            run_id, event_id, event_time_ms, magnitude, depth_km,
            latitude, longitude, place, event_type, rejection_reasons, ingested_at_utc
        )
        VALUES %s
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, tuples, page_size=page_size)
    return len(tuples)


def upsert_summary_tables(conn, summaries: dict[str, DataFrame]) -> dict[str, int]:
    """Upsert all 5 PySpark-computed summary tables idempotently."""
    counts: dict[str, int] = {}

    mag_cols = [
        "magnitude_category",
        "sort_order",
        "event_count",
        "avg_magnitude",
        "max_magnitude",
        "min_magnitude",
        "avg_depth_km",
        "tsunami_count",
        "avg_significance",
    ]
    mag_rows = _df_to_tuples(summaries["agg_magnitude_summary"], mag_cols)
    with conn.cursor() as cur:
        if mag_rows:
            execute_values(
                cur,
                """
                INSERT INTO agg_magnitude_summary (
                    magnitude_category, sort_order, event_count, avg_magnitude,
                    max_magnitude, min_magnitude, avg_depth_km, tsunami_count, avg_significance
                ) VALUES %s
                ON CONFLICT (magnitude_category) DO UPDATE SET
                    sort_order = EXCLUDED.sort_order,
                    event_count = EXCLUDED.event_count,
                    avg_magnitude = EXCLUDED.avg_magnitude,
                    max_magnitude = EXCLUDED.max_magnitude,
                    min_magnitude = EXCLUDED.min_magnitude,
                    avg_depth_km = EXCLUDED.avg_depth_km,
                    tsunami_count = EXCLUDED.tsunami_count,
                    avg_significance = EXCLUDED.avg_significance,
                    updated_at_utc = NOW()
                """,
                mag_rows,
            )
    counts["agg_magnitude_summary"] = len(mag_rows)

    depth_cols = [
        "depth_category",
        "sort_order",
        "event_count",
        "avg_magnitude",
        "max_magnitude",
        "avg_depth_km",
        "min_depth_km",
        "max_depth_km",
        "tsunami_count",
        "avg_significance",
    ]
    depth_rows = _df_to_tuples(summaries["agg_depth_summary"], depth_cols)
    with conn.cursor() as cur:
        if depth_rows:
            execute_values(
                cur,
                """
                INSERT INTO agg_depth_summary (
                    depth_category, sort_order, event_count, avg_magnitude, max_magnitude,
                    avg_depth_km, min_depth_km, max_depth_km, tsunami_count, avg_significance
                ) VALUES %s
                ON CONFLICT (depth_category) DO UPDATE SET
                    sort_order = EXCLUDED.sort_order,
                    event_count = EXCLUDED.event_count,
                    avg_magnitude = EXCLUDED.avg_magnitude,
                    max_magnitude = EXCLUDED.max_magnitude,
                    avg_depth_km = EXCLUDED.avg_depth_km,
                    min_depth_km = EXCLUDED.min_depth_km,
                    max_depth_km = EXCLUDED.max_depth_km,
                    tsunami_count = EXCLUDED.tsunami_count,
                    avg_significance = EXCLUDED.avg_significance,
                    updated_at_utc = NOW()
                """,
                depth_rows,
            )
    counts["agg_depth_summary"] = len(depth_rows)

    daily_cols = [
        "event_date_utc",
        "day_of_week",
        "event_count",
        "avg_magnitude",
        "max_magnitude",
        "avg_depth_km",
        "strong_event_count",
        "tsunami_count",
    ]
    daily_rows = _df_to_tuples(summaries["agg_temporal_daily"], daily_cols)
    with conn.cursor() as cur:
        if daily_rows:
            execute_values(
                cur,
                """
                INSERT INTO agg_temporal_daily (
                    event_date_utc, day_of_week, event_count, avg_magnitude,
                    max_magnitude, avg_depth_km, strong_event_count, tsunami_count
                ) VALUES %s
                ON CONFLICT (event_date_utc) DO UPDATE SET
                    day_of_week = EXCLUDED.day_of_week,
                    event_count = EXCLUDED.event_count,
                    avg_magnitude = EXCLUDED.avg_magnitude,
                    max_magnitude = EXCLUDED.max_magnitude,
                    avg_depth_km = EXCLUDED.avg_depth_km,
                    strong_event_count = EXCLUDED.strong_event_count,
                    tsunami_count = EXCLUDED.tsunami_count,
                    updated_at_utc = NOW()
                """,
                daily_rows,
            )
    counts["agg_temporal_daily"] = len(daily_rows)

    hourly_cols = [
        "event_hour_utc",
        "event_count",
        "avg_magnitude",
        "max_magnitude",
        "avg_depth_km",
    ]
    hourly_rows = _df_to_tuples(summaries["agg_temporal_hourly"], hourly_cols)
    with conn.cursor() as cur:
        if hourly_rows:
            execute_values(
                cur,
                """
                INSERT INTO agg_temporal_hourly (
                    event_hour_utc, event_count, avg_magnitude, max_magnitude, avg_depth_km
                ) VALUES %s
                ON CONFLICT (event_hour_utc) DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    avg_magnitude = EXCLUDED.avg_magnitude,
                    max_magnitude = EXCLUDED.max_magnitude,
                    avg_depth_km = EXCLUDED.avg_depth_km,
                    updated_at_utc = NOW()
                """,
                hourly_rows,
            )
    counts["agg_temporal_hourly"] = len(hourly_rows)

    geo_cols = [
        "country_region",
        "region_type",
        "event_count",
        "avg_magnitude",
        "max_magnitude",
        "avg_depth_km",
        "shallow_event_count",
        "tsunami_count",
        "avg_significance",
    ]
    geo_rows = _df_to_tuples(summaries["agg_geography_summary"], geo_cols)
    with conn.cursor() as cur:
        if geo_rows:
            execute_values(
                cur,
                """
                INSERT INTO agg_geography_summary (
                    country_region, region_type, event_count, avg_magnitude, max_magnitude,
                    avg_depth_km, shallow_event_count, tsunami_count, avg_significance
                ) VALUES %s
                ON CONFLICT (country_region) DO UPDATE SET
                    region_type = EXCLUDED.region_type,
                    event_count = EXCLUDED.event_count,
                    avg_magnitude = EXCLUDED.avg_magnitude,
                    max_magnitude = EXCLUDED.max_magnitude,
                    avg_depth_km = EXCLUDED.avg_depth_km,
                    shallow_event_count = EXCLUDED.shallow_event_count,
                    tsunami_count = EXCLUDED.tsunami_count,
                    avg_significance = EXCLUDED.avg_significance,
                    updated_at_utc = NOW()
                """,
                geo_rows,
            )
    counts["agg_geography_summary"] = len(geo_rows)

    return counts


def record_pipeline_audit(
    conn,
    *,
    run_id: str,
    window_start_utc: str,
    window_end_utc: str,
    raw_count: int,
    clean_count: int,
    rejected_count: int,
    loaded_count: int,
    chunks_fetched: int,
    boundary_dedup_dropped: int,
    execution_duration_sec: float,
    status: str,
    notes: str | None = None,
) -> None:
    """Insert or update a persistent run-audit entry in pipeline_run_audit."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_run_audit (
                run_id, window_start_utc, window_end_utc, raw_count, clean_count,
                rejected_count, loaded_count, chunks_fetched, boundary_dedup_dropped,
                execution_duration_sec, status, notes
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id) DO UPDATE SET
                loaded_count = EXCLUDED.loaded_count,
                execution_duration_sec = EXCLUDED.execution_duration_sec,
                status = EXCLUDED.status,
                notes = EXCLUDED.notes
            """,
            (
                run_id,
                window_start_utc,
                window_end_utc,
                raw_count,
                clean_count,
                rejected_count,
                loaded_count,
                chunks_fetched,
                boundary_dedup_dropped,
                round(execution_duration_sec, 3),
                status,
                notes,
            ),
        )


def load_pipeline_outputs(
    database_url: str,
    *,
    run_id: str,
    window_start_utc: str,
    window_end_utc: str,
    enriched_df: DataFrame,
    quarantine_df: DataFrame,
    summaries: dict[str, DataFrame],
    raw_count: int,
    clean_count: int,
    rejected_count: int,
    chunks_fetched: int,
    boundary_dedup_dropped: int,
    execution_duration_sec: float,
    notes: str | None = None,
    schema_path: Path = DEFAULT_SCHEMA_PATH,
) -> dict[str, Any]:
    """Transactionally load fact, quarantine, summary, and audit tables."""
    conn = get_connection(database_url)
    try:
        apply_schema(conn, schema_path=schema_path)
        loaded_facts = upsert_fact_earthquakes(conn, enriched_df)
        loaded_quarantine = insert_quarantine_records(conn, quarantine_df, run_id=run_id)
        summary_counts = upsert_summary_tables(conn, summaries)
        record_pipeline_audit(
            conn,
            run_id=run_id,
            window_start_utc=window_start_utc,
            window_end_utc=window_end_utc,
            raw_count=raw_count,
            clean_count=clean_count,
            rejected_count=rejected_count,
            loaded_count=loaded_facts,
            chunks_fetched=chunks_fetched,
            boundary_dedup_dropped=boundary_dedup_dropped,
            execution_duration_sec=execution_duration_sec,
            status="SUCCESS",
            notes=notes,
        )
        conn.commit()
        integrity = verify_warehouse_integrity(conn)
        return {
            "loaded_facts": loaded_facts,
            "loaded_quarantine": loaded_quarantine,
            "summary_counts": summary_counts,
            "integrity": integrity,
        }
    except Exception as exc:
        conn.rollback()
        try:
            record_pipeline_audit(
                conn,
                run_id=run_id,
                window_start_utc=window_start_utc,
                window_end_utc=window_end_utc,
                raw_count=raw_count,
                clean_count=clean_count,
                rejected_count=rejected_count,
                loaded_count=0,
                chunks_fetched=chunks_fetched,
                boundary_dedup_dropped=boundary_dedup_dropped,
                execution_duration_sec=execution_duration_sec,
                status="FAILED",
                notes=str(exc)[:500],
            )
            conn.commit()
        except Exception:
            conn.rollback()
        raise
    finally:
        conn.close()


def verify_warehouse_integrity(conn) -> dict[str, Any]:
    """Run SQL integrity checks across all warehouse tables (including 0-duplicate PK check)."""
    queries = {
        "fact_earthquakes_rows": "SELECT COUNT(*) FROM fact_earthquakes",
        "fact_distinct_event_ids": "SELECT COUNT(DISTINCT event_id) FROM fact_earthquakes",
        "duplicate_event_ids": "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM fact_earthquakes",
        "quarantine_earthquakes_rows": "SELECT COUNT(*) FROM quarantine_earthquakes",
        "agg_magnitude_summary_rows": "SELECT COUNT(*) FROM agg_magnitude_summary",
        "agg_depth_summary_rows": "SELECT COUNT(*) FROM agg_depth_summary",
        "agg_temporal_daily_rows": "SELECT COUNT(*) FROM agg_temporal_daily",
        "agg_temporal_hourly_rows": "SELECT COUNT(*) FROM agg_temporal_hourly",
        "agg_geography_summary_rows": "SELECT COUNT(*) FROM agg_geography_summary",
        "pipeline_run_audit_rows": "SELECT COUNT(*) FROM pipeline_run_audit",
        "min_event_time_utc": "SELECT TO_CHAR(MIN(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') FROM fact_earthquakes",
        "max_event_time_utc": "SELECT TO_CHAR(MAX(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') FROM fact_earthquakes",
    }
    results: dict[str, Any] = {}
    with conn.cursor() as cur:
        for key, sql in queries.items():
            cur.execute(sql)
            results[key] = cur.fetchone()[0]
    return results
