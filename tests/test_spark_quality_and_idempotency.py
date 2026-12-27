"""PySpark Quality Gate, Feature Engineering, and Idempotency Tests.

Authored by: Naufal (l200240263-cell / L200240263) - Role 2: Spark & Warehouse Engineer
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

import pytest

from src.spark.transformer import (
    apply_quality_gates,
    build_spark_session,
    build_summary_tables,
    create_raw_dataframe,
    enrich_features,
    summarize_quarantine_reasons,
)
from src.warehouse.postgres_loader import load_pipeline_outputs


@pytest.fixture(scope="module")
def spark():
    session = build_spark_session("IPDS_QA_Test_Suite")
    yield session
    session.stop()


def _make_record(**overrides):
    base = {
        "event_id": "test_evt_1",
        "event_time_ms": int(datetime(2026, 12, 5, 14, 30, 0, tzinfo=timezone.utc).timestamp() * 1000),
        "updated_time_ms": int(datetime(2026, 12, 5, 14, 35, 0, tzinfo=timezone.utc).timestamp() * 1000),
        "magnitude": 5.4,
        "mag_type": "mww",
        "place": "32 km SW of Padang, Indonesia",
        "longitude": 100.1,
        "latitude": -1.1,
        "depth_km": 42.0,
        "event_type": "earthquake",
        "status": "reviewed",
        "tsunami_flag": 1,
        "significance": 510,
        "alert_level": "green",
        "felt_reports": 12,
        "cdi": 4.2,
        "mmi": 4.8,
        "nst": 85,
        "dmin": 1.1,
        "rms": 0.72,
        "gap": 45.0,
        "net": "us",
        "url": "https://earthquake.usgs.gov/earthquakes/eventpage/test_evt_1",
        "detail_url": "https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=test_evt_1",
        "ingested_at_utc": "2026-12-27T10:00:00Z",
    }
    base.update(overrides)
    return base


def test_quality_gates_separate_clean_and_quarantine_with_reasons(spark):
    records = [
        _make_record(event_id="valid_strong_shallow", magnitude=5.4, depth_km=42.0),
        _make_record(
            event_id="valid_minor_ca",
            magnitude=1.8,
            depth_km=12.0,
            place="10 km NE of The Geysers, CA",
            tsunami_flag=0,
            alert_level=None,
        ),
        _make_record(
            event_id="valid_deep_fiji",
            magnitude=4.6,
            depth_km=520.0,
            place="Fiji region",
            tsunami_flag=0,
            alert_level=None,
        ),
        _make_record(event_id=None, magnitude=2.1),  # MISSING_EVENT_ID
        _make_record(event_id="bad_neg_mag", magnitude=-0.4),  # INVALID_MAGNITUDE
        _make_record(event_id="bad_neg_depth", depth_km=-1.5),  # INVALID_DEPTH
        _make_record(event_id="bad_coords", latitude=99.0),  # INVALID_COORDINATES
        _make_record(
            event_id="bad_out_of_window",
            event_time_ms=int(datetime(2026, 11, 30, 23, 59, 59, tzinfo=timezone.utc).timestamp() * 1000),
        ),  # OUT_OF_UTC_WINDOW
    ]

    raw_df = create_raw_dataframe(spark, records)
    clean_df, quarantine_df = apply_quality_gates(
        raw_df,
        window_start_utc="2026-12-01T00:00:00Z",
        window_end_utc="2026-12-12T23:59:59Z",
    )

    assert clean_df.count() == 3
    assert quarantine_df.count() == 5

    reasons = {r["rule"]: r["count"] for r in summarize_quarantine_reasons(quarantine_df)}
    assert reasons["MISSING_EVENT_ID"] == 1
    assert reasons["INVALID_MAGNITUDE"] == 1
    assert reasons["INVALID_DEPTH"] == 1
    assert reasons["INVALID_COORDINATES"] == 1
    assert reasons["OUT_OF_UTC_WINDOW"] == 1

    enriched = enrich_features(clean_df, run_id="qa_test_run")
    by_id = {r["event_id"]: r.asDict() for r in enriched.collect()}

    assert by_id["valid_strong_shallow"]["magnitude_category"] == "Strong"
    assert by_id["valid_strong_shallow"]["depth_category"] == "Shallow"
    assert by_id["valid_strong_shallow"]["country_region"] == "Indonesia"
    assert by_id["valid_strong_shallow"]["event_hour_utc"] == 14

    assert by_id["valid_minor_ca"]["magnitude_category"] == "Minor"
    assert by_id["valid_minor_ca"]["country_region"] == "California, USA"
    assert by_id["valid_minor_ca"]["alert_level"] == "none"

    assert by_id["valid_deep_fiji"]["magnitude_category"] == "Moderate"
    assert by_id["valid_deep_fiji"]["depth_category"] == "Deep"

    summaries = build_summary_tables(enriched)
    assert summaries["agg_magnitude_summary"].count() == 3
    assert summaries["agg_depth_summary"].count() == 2


@pytest.mark.skipif(not os.getenv("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL not set")
def test_idempotent_rerun_produces_zero_duplicates(spark):
    db_url = os.environ["TEST_DATABASE_URL"]
    records = [
        _make_record(event_id="idem_1", magnitude=4.2, depth_km=20.0),
        _make_record(event_id="idem_2", magnitude=5.5, depth_km=120.0),
    ]
    raw_df = create_raw_dataframe(spark, records)
    clean_df, quarantine_df = apply_quality_gates(
        raw_df, "2026-12-01T00:00:00Z", "2026-12-12T23:59:59Z"
    )
    enriched_1 = enrich_features(clean_df, run_id="idem_run_1")
    summaries_1 = build_summary_tables(enriched_1)

    res1 = load_pipeline_outputs(
        db_url,
        run_id="idem_run_1",
        window_start_utc="2026-12-01T00:00:00Z",
        window_end_utc="2026-12-12T23:59:59Z",
        enriched_df=enriched_1,
        quarantine_df=quarantine_df,
        summaries=summaries_1,
        raw_count=2,
        clean_count=2,
        rejected_count=0,
        chunks_fetched=1,
        boundary_dedup_dropped=0,
        execution_duration_sec=1.0,
        notes="QA idempotency run 1",
    )

    # Re-run exact same window with updated magnitude for idem_1
    records_2 = [
        _make_record(event_id="idem_1", magnitude=4.5, depth_km=20.0),
        _make_record(event_id="idem_2", magnitude=5.5, depth_km=120.0),
    ]
    raw_df_2 = create_raw_dataframe(spark, records_2)
    clean_df_2, quarantine_df_2 = apply_quality_gates(
        raw_df_2, "2026-12-01T00:00:00Z", "2026-12-12T23:59:59Z"
    )
    enriched_2 = enrich_features(clean_df_2, run_id="idem_run_2")
    summaries_2 = build_summary_tables(enriched_2)

    res2 = load_pipeline_outputs(
        db_url,
        run_id="idem_run_2",
        window_start_utc="2026-12-01T00:00:00Z",
        window_end_utc="2026-12-12T23:59:59Z",
        enriched_df=enriched_2,
        quarantine_df=quarantine_df_2,
        summaries=summaries_2,
        raw_count=2,
        clean_count=2,
        rejected_count=0,
        chunks_fetched=1,
        boundary_dedup_dropped=0,
        execution_duration_sec=1.1,
        notes="QA idempotency run 2",
    )

    assert res1["integrity"]["duplicate_event_ids"] == 0
    assert res2["integrity"]["duplicate_event_ids"] == 0
    assert res2["integrity"]["fact_earthquakes_rows"] == res1["integrity"]["fact_earthquakes_rows"]
