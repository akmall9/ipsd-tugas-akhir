# QA Verification Matrix — Time-Windowed Cloud Data Platform (IPDS)

**Role 4 (Joint Team — Kemal, Naufal, Alfin)**

## 1. Automated QA Test Matrix

| QA ID | Dimension | Test Case | Expected Result | Verified By |
| :--- | :--- | :--- | :--- | :--- |
| **QA-01** | UTC Windowing & Boundaries | Reject naive (non-UTC) ISO-8601 timestamps; normalize `+07:00` WIB offset to exact UTC | `ValueError` on naive input; `07:00+07:00 == 00:00Z` | `tests/test_ingestion_boundaries.py` (Kemal) |
| **QA-02** | UTC Windowing & Boundaries | 12-day UTC slicing (`2026-12-01T00:00:00Z`..`2026-12-12T23:59:59Z`, 24h chunks) | 12 contiguous chunks with shared seam timestamps, zero off-by-one gaps | `tests/test_ingestion_boundaries.py` (Kemal) |
| **QA-03** | Seam Deduplication | Event landing on exact chunk seam returned by adjacent chunks | Deduplicated to 1 record; `boundary_dedup_dropped == 1` | `tests/test_ingestion_boundaries.py` (Kemal) |
| **QA-04** | Type Normalization | Mixed JSON numeric types (`mag: 4`, `depth: 10`, empty string `felt: ""`) | Safely normalized to Python `float`/`int`/`None` before Spark ingestion | `tests/test_ingestion_boundaries.py` (Kemal) |
| **QA-05** | PySpark Quality Gates | Mixed valid + 5 anomalous rows (`MISSING_EVENT_ID`, `INVALID_COORDINATES`, `INVALID_MAGNITUDE`, `INVALID_DEPTH`, `OUT_OF_UTC_WINDOW`) | Clean rows = 3, Quarantined rows = 5 with exact pipe-delimited `rejection_reasons` | `tests/test_spark_quality_and_idempotency.py` (Naufal) |
| **QA-06** | Feature Engineering | Classification of `magnitude_category`, `depth_category`, UTC hour, US state normalization (`CA` → `California, USA`) | Exact threshold classification & normalized region labels | `tests/test_spark_quality_and_idempotency.py` (Naufal) |
| **QA-07** | Idempotent Re-Run (Unit & Live) | Execute identical UTC window twice against PostgreSQL (`ON CONFLICT (event_id) DO UPDATE`) | `duplicate_event_ids == 0`; identical `fact_earthquakes` row count across runs; 2 audit entries in `pipeline_run_audit` | `tests/test_spark_quality_and_idempotency.py` & `FinalProject_IPSD_ETL.ipynb` (Naufal) |
| **QA-08** | Strict UTC Persistence | Store `TIMESTAMPTZ` from Spark into PostgreSQL on a WIB (`Asia/Jakarta`, UTC+7) host | `MIN(event_time_utc) >= 2026-12-01T00:00:00Z` and `MAX(event_time_utc) <= 2026-12-12T23:59:59Z` with zero +7h drift | `src/warehouse/postgres_loader.py` & live notebook run (Kemal & Naufal) |
| **QA-09** | Streamlit UI & Multi-Filters | Boot `app.py` against populated warehouse; verify KPI cards, 5 tabs, and interactive filter combinations (`Strong` + `Shallow`) | Zero runtime exceptions, zero deprecation warnings, KPI counts dynamically update vs total DB count | `streamlit.testing.v1.AppTest` (Alfin) |

## 2. Live Execution Verification (2026-12-01T00:00:00Z to 2026-12-12T23:59:59Z)
- **USGS Raw Records Extracted (12 daily UTC chunks):** `4,799`
- **Clean Records Loaded (`fact_earthquakes`):** `4,579` (`95.42%` pass rate)
- **Quarantined Records per Run:** `220` (`INVALID_MAGNITUDE`: 142, `INVALID_DEPTH`: 94; some rows triggered both rules)
- **Duplicate Primary Keys After Re-Run:** `0`
- **Pre-Aggregated Warehouse Tables:** 4 magnitude tiers, 3 depth zones, 12 UTC days, 24 UTC hours, 100 distinct countries/regions.
