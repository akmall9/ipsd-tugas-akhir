"""End-to-End Time-Windowed Cloud Data Platform ETL Runner.

Orchestrates:
- Role 1 (Kemal): UTC time-windowed USGS API ingestion with adaptive chunking
- Role 2 (Naufal): PySpark quality gates, feature engineering, multi-dimensional
  aggregations, and idempotent PostgreSQL/Supabase UPSERT + run-audit logging
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from src.config import PipelineConfig
from src.ingestion.usgs_client import fetch_usgs_window
from src.spark.transformer import (
    apply_quality_gates,
    build_spark_session,
    build_summary_tables,
    create_raw_dataframe,
    enrich_features,
    summarize_quarantine_reasons,
)
from src.warehouse.postgres_loader import load_pipeline_outputs

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("ipds.pipeline")


def run_etl_pipeline(
    config: PipelineConfig,
    *,
    dry_run: bool = False,
    notes: str | None = None,
) -> dict[str, Any]:
    """Execute the full UTC-windowed Ingestion -> PySpark -> PostgreSQL pipeline."""
    t0 = time.monotonic()
    run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    logger.info(
        "Starting ETL %s | UTC window: %s -> %s (chunk=%dh)",
        run_id,
        config.window_start_utc,
        config.window_end_utc,
        config.chunk_hours,
    )

    # Stage 1: Role 1 - UTC Windowed API Ingestion
    ingestion = fetch_usgs_window(
        window_start_utc=config.window_start_utc,
        window_end_utc=config.window_end_utc,
        chunk_hours=config.chunk_hours,
        api_url=config.api_url,
        timeout_sec=config.request_timeout_sec,
        max_retries=config.max_retries,
        backoff_base_sec=config.backoff_base_sec,
    )
    raw_count = len(ingestion.records)
    logger.info(
        "Ingestion complete: %d records (%d raw across %d chunks, %d boundary dedups) in %.2fs",
        raw_count,
        ingestion.raw_fetched_before_dedup,
        ingestion.chunks_fetched,
        ingestion.boundary_dedup_dropped,
        ingestion.elapsed_sec,
    )

    # Stage 2: Role 2 - PySpark Quality Gates, Enrichment & Aggregations
    spark = build_spark_session()
    try:
        raw_df = create_raw_dataframe(spark, ingestion.records)
        clean_df, quarantine_df = apply_quality_gates(
            raw_df,
            window_start_utc=ingestion.window_start_utc,
            window_end_utc=ingestion.window_end_utc,
        )
        enriched_df = enrich_features(clean_df, run_id=run_id).cache()
        quarantine_df = quarantine_df.cache()

        clean_count = enriched_df.count()
        rejected_count = quarantine_df.count()
        quarantine_breakdown = summarize_quarantine_reasons(quarantine_df)
        summaries = build_summary_tables(enriched_df)

        logger.info(
            "PySpark Quality Gate: raw=%d | clean=%d | quarantined=%d | breakdown=%s",
            raw_count,
            clean_count,
            rejected_count,
            quarantine_breakdown,
        )

        # Stage 3: Idempotent PostgreSQL / Supabase Load
        load_result: dict[str, Any] | None = None
        elapsed_sec = round(time.monotonic() - t0, 3)
        if not dry_run:
            if not config.database_url:
                raise ValueError("DATABASE_URL is not configured. Pass --db-url or set DATABASE_URL.")
            load_result = load_pipeline_outputs(
                database_url=config.database_url,
                run_id=run_id,
                window_start_utc=ingestion.window_start_utc,
                window_end_utc=ingestion.window_end_utc,
                enriched_df=enriched_df,
                quarantine_df=quarantine_df,
                summaries=summaries,
                raw_count=raw_count,
                clean_count=clean_count,
                rejected_count=rejected_count,
                chunks_fetched=ingestion.chunks_fetched,
                boundary_dedup_dropped=ingestion.boundary_dedup_dropped,
                execution_duration_sec=elapsed_sec,
                notes=notes,
            )
            elapsed_sec = round(time.monotonic() - t0, 3)
            logger.info("Warehouse load complete in %.2fs: %s", elapsed_sec, load_result["integrity"])

        return {
            "run_id": run_id,
            "window_start_utc": ingestion.window_start_utc,
            "window_end_utc": ingestion.window_end_utc,
            "chunks_fetched": ingestion.chunks_fetched,
            "raw_fetched_before_dedup": ingestion.raw_fetched_before_dedup,
            "boundary_dedup_dropped": ingestion.boundary_dedup_dropped,
            "raw_count": raw_count,
            "clean_count": clean_count,
            "rejected_count": rejected_count,
            "quarantine_breakdown": quarantine_breakdown,
            "execution_duration_sec": elapsed_sec,
            "load_result": load_result,
        }
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run IPDS Time-Windowed Earthquake ETL Pipeline")
    parser.add_argument("--start", dest="start_utc", default=None, help="UTC ISO-8601 start time")
    parser.add_argument("--end", dest="end_utc", default=None, help="UTC ISO-8601 end time")
    parser.add_argument("--chunk-hours", type=int, default=None, help="Chunk width in UTC hours")
    parser.add_argument("--db-url", dest="database_url", default=None, help="PostgreSQL/Supabase URI")
    parser.add_argument("--dry-run", action="store_true", help="Run ingestion + PySpark without DB write")
    parser.add_argument("--notes", default=None, help="Optional audit note for this run")
    args = parser.parse_args()

    cfg = PipelineConfig.from_env(
        window_start_utc=args.start_utc,
        window_end_utc=args.end_utc,
        chunk_hours=args.chunk_hours,
        database_url=args.database_url,
    )
    summary = run_etl_pipeline(cfg, dry_run=args.dry_run, notes=args.notes)
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
