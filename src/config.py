"""Central configuration for the Time-Windowed Cloud Data Platform (IPDS).

Authored by: Kemal (akmall9 / L200240101) - Role 1: Ingestion & Time-Window Engineer
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

USGS_API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
USGS_MAX_EVENTS_PER_REQUEST = 20_000
SAFE_SUBWINDOW_THRESHOLD = 15_000

DEFAULT_WINDOW_START_UTC = os.getenv("WINDOW_START_UTC", "2026-12-01T00:00:00Z")
DEFAULT_WINDOW_END_UTC = os.getenv("WINDOW_END_UTC", "2026-12-12T23:59:59Z")
DEFAULT_CHUNK_HOURS = int(os.getenv("CHUNK_HOURS", "24"))

REQUEST_TIMEOUT_SEC = int(os.getenv("REQUEST_TIMEOUT_SEC", "30"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "4"))
BACKOFF_BASE_SEC = float(os.getenv("BACKOFF_BASE_SEC", "1.5"))


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable runtime parameters for an ingestion + ETL run."""

    window_start_utc: str = DEFAULT_WINDOW_START_UTC
    window_end_utc: str = DEFAULT_WINDOW_END_UTC
    chunk_hours: int = DEFAULT_CHUNK_HOURS
    api_url: str = USGS_API_URL
    request_timeout_sec: int = REQUEST_TIMEOUT_SEC
    max_retries: int = MAX_RETRIES
    backoff_base_sec: float = BACKOFF_BASE_SEC
    database_url: str | None = None

    @classmethod
    def from_env(
        cls,
        window_start_utc: str | None = None,
        window_end_utc: str | None = None,
        chunk_hours: int | None = None,
        database_url: str | None = None,
    ) -> "PipelineConfig":
        return cls(
            window_start_utc=window_start_utc or DEFAULT_WINDOW_START_UTC,
            window_end_utc=window_end_utc or DEFAULT_WINDOW_END_UTC,
            chunk_hours=chunk_hours if chunk_hours is not None else DEFAULT_CHUNK_HOURS,
            database_url=database_url or os.getenv("DATABASE_URL"),
        )
