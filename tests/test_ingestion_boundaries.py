"""Unit & Boundary Integrity Tests for Role 1 (UTC Time-Windowed Ingestion).

Authored by: Kemal (akmall9 / L200240101) - Role 1: Ingestion & Time-Window Engineer
"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from src.ingestion.usgs_client import (
    fetch_usgs_window,
    flatten_usgs_feature,
    format_utc_iso8601,
    generate_utc_chunks,
    parse_utc_iso8601,
)


def test_parse_utc_iso8601_accepts_z_and_offset_and_normalizes():
    dt_z = parse_utc_iso8601("2026-12-01T00:00:00Z")
    assert dt_z == datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # +07:00 (WIB) 07:00:00 must equal 00:00:00 UTC without timezone drift
    dt_wib = parse_utc_iso8601("2026-12-01T07:00:00+07:00")
    assert dt_wib == dt_z
    assert format_utc_iso8601(dt_wib) == "2026-12-01T00:00:00Z"


def test_parse_utc_iso8601_rejects_naive_timestamp():
    with pytest.raises(ValueError, match="Naive timestamp"):
        parse_utc_iso8601("2026-12-01T00:00:00")


def test_generate_utc_chunks_contiguous_no_off_by_one_gap():
    start = parse_utc_iso8601("2026-12-01T00:00:00Z")
    end = parse_utc_iso8601("2026-12-12T23:59:59Z")
    chunks = generate_utc_chunks(start, end, chunk_hours=24)

    assert len(chunks) == 12
    assert chunks[0][0] == start
    assert chunks[-1][1] == end

    # Every adjacent pair shares the exact boundary instant (no gap)
    for i in range(len(chunks) - 1):
        assert chunks[i][1] == chunks[i + 1][0]


def test_generate_utc_chunks_rejects_inverted_window():
    start = parse_utc_iso8601("2026-12-12T00:00:00Z")
    end = parse_utc_iso8601("2026-12-01T00:00:00Z")
    with pytest.raises(ValueError, match="greater than or equal"):
        generate_utc_chunks(start, end)


def test_flatten_usgs_feature_normalizes_mixed_numeric_types():
    feature = {
        "id": "us7000abcd",
        "properties": {
            "time": 1796083200000,  # exact 2026-12-01T00:00:00Z
            "updated": 1796083500000,
            "mag": 4,  # integer JSON value -> must normalize to float 4.0
            "magType": "mb",
            "place": "45 km SE of Banda Aceh, Indonesia",
            "type": "earthquake",
            "status": "reviewed",
            "tsunami": 0,
            "sig": 246,
            "alert": None,
            "felt": "",
            "cdi": None,
            "mmi": 3,
            "nst": 25,
            "dmin": 1.2,
            "rms": 0.65,
            "gap": 72,
            "net": "us",
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000abcd",
            "detail": "https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=us7000abcd",
        },
        "geometry": {"type": "Point", "coordinates": [95.5, 5.2, 10]},
    }
    row = flatten_usgs_feature(feature, ingested_at_utc="2026-12-27T10:00:00Z")

    assert row["event_id"] == "us7000abcd"
    assert isinstance(row["magnitude"], float) and row["magnitude"] == 4.0
    assert isinstance(row["depth_km"], float) and row["depth_km"] == 10.0
    assert isinstance(row["mmi"], float) and row["mmi"] == 3.0
    assert row["felt_reports"] is None
    assert row["alert_level"] is None


def test_fetch_usgs_window_deduplicates_chunk_seam_events():
    seam_event = {
        "id": "seam_evt_001",
        "properties": {"time": 1796169600000, "mag": 3.2, "place": "Alaska", "type": "earthquake"},
        "geometry": {"coordinates": [-150.0, 61.0, 25.0]},
    }
    day2_event = {
        "id": "day2_evt_002",
        "properties": {"time": 1796173200000, "mag": 4.5, "place": "Japan", "type": "earthquake"},
        "geometry": {"coordinates": [140.0, 35.0, 40.0]},
    }

    resp1 = MagicMock(status_code=200)
    resp1.json.return_value = {"features": [seam_event]}
    resp2 = MagicMock(status_code=200)
    resp2.json.return_value = {"features": [seam_event, day2_event]}

    mock_session = MagicMock()
    mock_session.headers = {}
    mock_session.get.side_effect = [resp1, resp2]

    result = fetch_usgs_window(
        window_start_utc="2026-12-01T00:00:00Z",
        window_end_utc="2026-12-02T23:59:59Z",
        chunk_hours=24,
        session=mock_session,
    )

    assert result.chunks_fetched == 2
    assert result.raw_fetched_before_dedup == 3
    assert result.boundary_dedup_dropped == 1
    assert len(result.records) == 2
    assert [r["event_id"] for r in result.records] == ["seam_evt_001", "day2_evt_002"]
