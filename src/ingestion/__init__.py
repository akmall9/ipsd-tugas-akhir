"""Role 1: UTC Time-Windowed Ingestion package."""

from .usgs_client import (
    ChunkLog,
    IngestionResult,
    fetch_usgs_window,
    flatten_usgs_feature,
    format_utc_iso8601,
    generate_utc_chunks,
    parse_utc_iso8601,
)

__all__ = [
    "ChunkLog",
    "IngestionResult",
    "fetch_usgs_window",
    "flatten_usgs_feature",
    "format_utc_iso8601",
    "generate_utc_chunks",
    "parse_utc_iso8601",
]
