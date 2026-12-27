"""UTC Time-Windowed USGS Earthquake API Ingestion Client.

Authored by: Kemal (akmall9 / L200240101) - Role 1: Ingestion & Time-Window Engineer

Key engineering guarantees:
1. Strict UTC ISO-8601 window parameterization (no fixed `limit=N` shortcut).
2. Automatic daily/sub-window slicing plus recursive bisection if a slice
   approaches the USGS FDSN 20,000-event ceiling.
3. Resilient retry with exponential backoff and HTTP 429 Retry-After support.
4. Boundary-safe deduplication across contiguous UTC chunk seams (eliminates
   millisecond off-by-one gaps without creating duplicate event_ids).
5. Defensive raw JSON flattening and Python scalar type normalization prior
   to Spark schema ingestion.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from src.config import (
    BACKOFF_BASE_SEC,
    DEFAULT_CHUNK_HOURS,
    MAX_RETRIES,
    REQUEST_TIMEOUT_SEC,
    SAFE_SUBWINDOW_THRESHOLD,
    USGS_API_URL,
)

logger = logging.getLogger(__name__)


@dataclass
class ChunkLog:
    """Telemetry for a single UTC sub-window HTTP request."""

    chunk_start_utc: str
    chunk_end_utc: str
    feature_count: int
    status_code: int
    elapsed_sec: float
    bisected: bool = False


@dataclass
class IngestionResult:
    """Structured output of a complete UTC time-window extraction."""

    window_start_utc: str
    window_end_utc: str
    records: list[dict[str, Any]]
    raw_fetched_before_dedup: int
    boundary_dedup_dropped: int
    chunks_fetched: int
    elapsed_sec: float
    chunk_logs: list[ChunkLog] = field(default_factory=list)


def parse_utc_iso8601(ts_str: str) -> datetime:
    """Parse an ISO-8601 timestamp string and normalize strictly to UTC.

    Rejects naive timestamps (no 'Z' or explicit UTC offset) to prevent subtle
    local-timezone shift bugs.
    """
    if not isinstance(ts_str, str) or not ts_str.strip():
        raise ValueError("Timestamp must be a non-empty ISO-8601 UTC string.")

    normalized = ts_str.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"

    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 timestamp '{ts_str}': {exc}") from exc

    if dt.tzinfo is None:
        raise ValueError(
            f"Naive timestamp '{ts_str}' rejected. Specify explicit UTC ('Z' or '+00:00')."
        )
    return dt.astimezone(timezone.utc)


def format_utc_iso8601(dt: datetime, include_ms: bool = False) -> str:
    """Format a timezone-aware datetime as canonical ISO-8601 UTC ('...Z')."""
    utc_dt = dt.astimezone(timezone.utc)
    if include_ms or utc_dt.microsecond:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc_dt.microsecond // 1000:03d}Z"
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_utc_chunks(
    start_utc: datetime,
    end_utc: datetime,
    chunk_hours: int = DEFAULT_CHUNK_HOURS,
) -> list[tuple[datetime, datetime]]:
    """Slice [start_utc, end_utc] into contiguous UTC sub-windows.

    Adjacent chunks share the exact boundary instant (e.g. T00:00:00Z) so that
    no sub-second event between 23:59:59.000Z and 00:00:00.000Z can ever fall
    into a gap. Boundary overlaps are cleanly resolved by event_id deduplication.
    """
    if chunk_hours <= 0:
        raise ValueError("chunk_hours must be positive.")
    if end_utc < start_utc:
        raise ValueError("window_end_utc must be greater than or equal to window_start_utc.")

    if start_utc == end_utc:
        return [(start_utc, end_utc)]

    delta = timedelta(hours=chunk_hours)
    chunks: list[tuple[datetime, datetime]] = []
    cursor = start_utc
    while cursor < end_utc:
        next_cursor = min(cursor + delta, end_utc)
        chunks.append((cursor, next_cursor))
        cursor = next_cursor
    return chunks


def _to_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _to_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _to_str(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text if text else None


def flatten_usgs_feature(feature: dict[str, Any], ingested_at_utc: str) -> dict[str, Any]:
    """Flatten a single USGS GeoJSON feature into a strictly typed Python dict.

    Normalizes numeric fields (int/float) and nullable strings upfront so that
    downstream PySpark DataFrame creation with an explicit StructType never
    fails on mixed JSON types (e.g., JSON integer 2 vs float 2.0).
    """
    props = feature.get("properties") or {}
    geom = feature.get("geometry") or {}
    coords = geom.get("coordinates") or []

    lon = _to_float(coords[0]) if len(coords) > 0 else None
    lat = _to_float(coords[1]) if len(coords) > 1 else None
    depth_km = _to_float(coords[2]) if len(coords) > 2 else None

    return {
        "event_id": _to_str(feature.get("id")),
        "event_time_ms": _to_int(props.get("time")),
        "updated_time_ms": _to_int(props.get("updated")),
        "magnitude": _to_float(props.get("mag")),
        "mag_type": _to_str(props.get("magType")),
        "place": _to_str(props.get("place")),
        "longitude": lon,
        "latitude": lat,
        "depth_km": depth_km,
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


def _request_usgs_chunk(
    session: requests.Session,
    api_url: str,
    chunk_start: datetime,
    chunk_end: datetime,
    timeout_sec: int,
    max_retries: int,
    backoff_base_sec: float,
) -> tuple[list[dict[str, Any]], int, float]:
    """Fetch a single UTC chunk with exponential backoff and rate-limit handling."""
    params = {
        "format": "geojson",
        "starttime": format_utc_iso8601(chunk_start),
        "endtime": format_utc_iso8601(chunk_end),
        "orderby": "time-asc",
    }

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        t0 = time.monotonic()
        try:
            resp = session.get(api_url, params=params, timeout=timeout_sec)
            elapsed = time.monotonic() - t0

            if resp.status_code == 200:
                payload = resp.json()
                features = payload.get("features") or []
                return features, resp.status_code, elapsed

            if resp.status_code == 400 and "exceeds search limit" in resp.text.lower():
                raise OverflowError(
                    f"USGS chunk {params['starttime']}..{params['endtime']} exceeded 20,000 limit."
                )

            if resp.status_code in (429, 500, 502, 503, 504):
                retry_after = resp.headers.get("Retry-After")
                sleep_sec = (
                    float(retry_after)
                    if retry_after and retry_after.replace(".", "", 1).isdigit()
                    else backoff_base_sec * (2 ** (attempt - 1))
                )
                logger.warning(
                    "HTTP %s for chunk %s..%s (attempt %d/%d). Retrying in %.1fs...",
                    resp.status_code,
                    params["starttime"],
                    params["endtime"],
                    attempt,
                    max_retries,
                    sleep_sec,
                )
                time.sleep(sleep_sec)
                last_error = RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
                continue

            resp.raise_for_status()

        except OverflowError:
            raise
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < max_retries:
                sleep_sec = backoff_base_sec * (2 ** (attempt - 1))
                logger.warning(
                    "Request error on chunk %s..%s (attempt %d/%d): %s. Retrying in %.1fs...",
                    params["starttime"],
                    params["endtime"],
                    attempt,
                    max_retries,
                    exc,
                    sleep_sec,
                )
                time.sleep(sleep_sec)

    raise RuntimeError(
        f"Failed to fetch USGS chunk {params['starttime']}..{params['endtime']} "
        f"after {max_retries} attempts: {last_error}"
    )


def _fetch_adaptive_chunk(
    session: requests.Session,
    api_url: str,
    chunk_start: datetime,
    chunk_end: datetime,
    timeout_sec: int,
    max_retries: int,
    backoff_base_sec: float,
    chunk_logs: list[ChunkLog],
    max_bisect_depth: int = 4,
) -> list[dict[str, Any]]:
    """Fetch a chunk, automatically bisecting if volume nears the 20,000 API cap."""
    try:
        features, status_code, elapsed = _request_usgs_chunk(
            session=session,
            api_url=api_url,
            chunk_start=chunk_start,
            chunk_end=chunk_end,
            timeout_sec=timeout_sec,
            max_retries=max_retries,
            backoff_base_sec=backoff_base_sec,
        )
        needs_bisect = len(features) >= SAFE_SUBWINDOW_THRESHOLD and max_bisect_depth > 0
        chunk_logs.append(
            ChunkLog(
                chunk_start_utc=format_utc_iso8601(chunk_start),
                chunk_end_utc=format_utc_iso8601(chunk_end),
                feature_count=len(features),
                status_code=status_code,
                elapsed_sec=round(elapsed, 3),
                bisected=needs_bisect,
            )
        )
        if not needs_bisect:
            return features
    except OverflowError:
        if max_bisect_depth <= 0:
            raise
        chunk_logs.append(
            ChunkLog(
                chunk_start_utc=format_utc_iso8601(chunk_start),
                chunk_end_utc=format_utc_iso8601(chunk_end),
                feature_count=-1,
                status_code=400,
                elapsed_sec=0.0,
                bisected=True,
            )
        )

    midpoint = chunk_start + (chunk_end - chunk_start) / 2
    left = _fetch_adaptive_chunk(
        session,
        api_url,
        chunk_start,
        midpoint,
        timeout_sec,
        max_retries,
        backoff_base_sec,
        chunk_logs,
        max_bisect_depth - 1,
    )
    right = _fetch_adaptive_chunk(
        session,
        api_url,
        midpoint,
        chunk_end,
        timeout_sec,
        max_retries,
        backoff_base_sec,
        chunk_logs,
        max_bisect_depth - 1,
    )
    return left + right


def fetch_usgs_window(
    window_start_utc: str,
    window_end_utc: str,
    chunk_hours: int = DEFAULT_CHUNK_HOURS,
    api_url: str = USGS_API_URL,
    timeout_sec: int = REQUEST_TIMEOUT_SEC,
    max_retries: int = MAX_RETRIES,
    backoff_base_sec: float = BACKOFF_BASE_SEC,
    session: requests.Session | None = None,
) -> IngestionResult:
    """Extract all USGS earthquake events within an explicit UTC time window.

    Args:
        window_start_utc: Inclusive ISO-8601 UTC start (e.g. '2026-12-01T00:00:00Z').
        window_end_utc: Inclusive ISO-8601 UTC end (e.g. '2026-12-12T23:59:59Z').
        chunk_hours: Width of each sub-window slice in hours (default 24h).

    Returns:
        IngestionResult containing flattened, normalized, boundary-deduplicated records.
    """
    t_total = time.monotonic()
    start_dt = parse_utc_iso8601(window_start_utc)
    end_dt = parse_utc_iso8601(window_end_utc)
    chunks = generate_utc_chunks(start_dt, end_dt, chunk_hours=chunk_hours)
    ingested_at_utc = format_utc_iso8601(datetime.now(timezone.utc))

    owns_session = session is None
    http = session or requests.Session()
    http.headers.setdefault(
        "User-Agent", "IPDS-TimeWindowed-Cloud-Data-Platform/1.0 (UMS Capstone)"
    )

    chunk_logs: list[ChunkLog] = []
    raw_features: list[dict[str, Any]] = []
    try:
        for chunk_start, chunk_end in chunks:
            chunk_features = _fetch_adaptive_chunk(
                session=http,
                api_url=api_url,
                chunk_start=chunk_start,
                chunk_end=chunk_end,
                timeout_sec=timeout_sec,
                max_retries=max_retries,
                backoff_base_sec=backoff_base_sec,
                chunk_logs=chunk_logs,
            )
            raw_features.extend(chunk_features)
    finally:
        if owns_session:
            http.close()

    # Flatten and deduplicate boundary overlaps while preserving anomalous
    # records with missing IDs so PySpark's Quality Gate can audit & quarantine them.
    seen_ids: set[str] = set()
    records: list[dict[str, Any]] = []
    boundary_dedup_dropped = 0

    for feat in raw_features:
        flat = flatten_usgs_feature(feat, ingested_at_utc=ingested_at_utc)
        eid = flat["event_id"]
        if eid is not None:
            if eid in seen_ids:
                boundary_dedup_dropped += 1
                continue
            seen_ids.add(eid)
        records.append(flat)

    elapsed_total = round(time.monotonic() - t_total, 3)
    return IngestionResult(
        window_start_utc=format_utc_iso8601(start_dt),
        window_end_utc=format_utc_iso8601(end_dt),
        records=records,
        raw_fetched_before_dedup=len(raw_features),
        boundary_dedup_dropped=boundary_dedup_dropped,
        chunks_fetched=len(chunk_logs),
        elapsed_sec=elapsed_total,
        chunk_logs=chunk_logs,
    )
