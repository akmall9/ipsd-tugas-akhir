-- ============================================================================
-- Time-Windowed Cloud Data Platform (IPDS Final Project)
-- PostgreSQL / Supabase Warehouse DDL Schema
-- Authored by: Naufal (l200240263-cell / L200240263)
-- Role 2: Spark & Warehouse Engineer
-- ============================================================================

-- 1. Clean Event-Level Fact Table (Idempotent UPSERT target on event_id)
CREATE TABLE IF NOT EXISTS fact_earthquakes (
    event_id            TEXT PRIMARY KEY,
    event_time_utc      TIMESTAMPTZ NOT NULL,
    updated_time_utc    TIMESTAMPTZ,
    event_date_utc      DATE NOT NULL,
    event_hour_utc      SMALLINT NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    day_of_week         TEXT NOT NULL,
    day_of_week_num     SMALLINT NOT NULL CHECK (day_of_week_num BETWEEN 1 AND 7),
    magnitude           DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    mag_type            TEXT,
    magnitude_category  TEXT NOT NULL CHECK (magnitude_category IN ('Minor', 'Light', 'Moderate', 'Strong')),
    depth_km            DOUBLE PRECISION NOT NULL CHECK (depth_km >= 0),
    depth_category      TEXT NOT NULL CHECK (depth_category IN ('Shallow', 'Intermediate', 'Deep')),
    latitude            DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude           DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    place               TEXT,
    country_region      TEXT NOT NULL,
    region_type         TEXT NOT NULL CHECK (region_type IN ('Land/Country', 'Oceanic/Ridge')),
    event_type          TEXT NOT NULL DEFAULT 'earthquake',
    status              TEXT,
    tsunami_flag        SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    significance        INTEGER,
    alert_level         TEXT NOT NULL DEFAULT 'none',
    felt_reports        INTEGER,
    cdi                 DOUBLE PRECISION,
    mmi                 DOUBLE PRECISION,
    nst                 INTEGER,
    dmin                DOUBLE PRECISION,
    rms                 DOUBLE PRECISION,
    gap                 DOUBLE PRECISION,
    net                 TEXT,
    url                 TEXT,
    last_run_id         TEXT NOT NULL,
    ingested_at_utc     TIMESTAMPTZ NOT NULL,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_eq_time_utc   ON fact_earthquakes (event_time_utc DESC);
CREATE INDEX IF NOT EXISTS idx_fact_eq_date_utc   ON fact_earthquakes (event_date_utc);
CREATE INDEX IF NOT EXISTS idx_fact_eq_country    ON fact_earthquakes (country_region);
CREATE INDEX IF NOT EXISTS idx_fact_eq_mag_cat    ON fact_earthquakes (magnitude_category, magnitude);
CREATE INDEX IF NOT EXISTS idx_fact_eq_depth_cat  ON fact_earthquakes (depth_category, depth_km);
CREATE INDEX IF NOT EXISTS idx_fact_eq_risk       ON fact_earthquakes (tsunami_flag, alert_level, event_type);

-- 2. Data Quality Quarantine Table (Rejected / Anomalous Records)
CREATE TABLE IF NOT EXISTS quarantine_earthquakes (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    run_id              TEXT NOT NULL,
    event_id            TEXT,
    event_time_ms       BIGINT,
    magnitude           DOUBLE PRECISION,
    depth_km            DOUBLE PRECISION,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    place               TEXT,
    event_type          TEXT,
    rejection_reasons   TEXT NOT NULL,
    ingested_at_utc     TIMESTAMPTZ NOT NULL,
    quarantined_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_run_id  ON quarantine_earthquakes (run_id);
CREATE INDEX IF NOT EXISTS idx_quarantine_reasons ON quarantine_earthquakes (rejection_reasons);

-- 3. Multi-Dimensional Summary Table: Magnitude Tier
CREATE TABLE IF NOT EXISTS agg_magnitude_summary (
    magnitude_category  TEXT PRIMARY KEY,
    sort_order          SMALLINT NOT NULL,
    event_count         INTEGER NOT NULL,
    avg_magnitude       DOUBLE PRECISION,
    max_magnitude       DOUBLE PRECISION,
    min_magnitude       DOUBLE PRECISION,
    avg_depth_km        DOUBLE PRECISION,
    tsunami_count       INTEGER NOT NULL DEFAULT 0,
    avg_significance    DOUBLE PRECISION,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Multi-Dimensional Summary Table: Depth Zone
CREATE TABLE IF NOT EXISTS agg_depth_summary (
    depth_category      TEXT PRIMARY KEY,
    sort_order          SMALLINT NOT NULL,
    event_count         INTEGER NOT NULL,
    avg_magnitude       DOUBLE PRECISION,
    max_magnitude       DOUBLE PRECISION,
    avg_depth_km        DOUBLE PRECISION,
    min_depth_km        DOUBLE PRECISION,
    max_depth_km        DOUBLE PRECISION,
    tsunami_count       INTEGER NOT NULL DEFAULT 0,
    avg_significance    DOUBLE PRECISION,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Multi-Dimensional Summary Table: Daily UTC Trend
CREATE TABLE IF NOT EXISTS agg_temporal_daily (
    event_date_utc      DATE PRIMARY KEY,
    day_of_week         TEXT NOT NULL,
    event_count         INTEGER NOT NULL,
    avg_magnitude       DOUBLE PRECISION,
    max_magnitude       DOUBLE PRECISION,
    avg_depth_km        DOUBLE PRECISION,
    strong_event_count  INTEGER NOT NULL DEFAULT 0,
    tsunami_count       INTEGER NOT NULL DEFAULT 0,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. Multi-Dimensional Summary Table: Hourly UTC Distribution (0..23)
CREATE TABLE IF NOT EXISTS agg_temporal_hourly (
    event_hour_utc      SMALLINT PRIMARY KEY CHECK (event_hour_utc BETWEEN 0 AND 23),
    event_count         INTEGER NOT NULL,
    avg_magnitude       DOUBLE PRECISION,
    max_magnitude       DOUBLE PRECISION,
    avg_depth_km        DOUBLE PRECISION,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 7. Multi-Dimensional Summary Table: Geography / Country-Region Ranking
CREATE TABLE IF NOT EXISTS agg_geography_summary (
    country_region      TEXT PRIMARY KEY,
    region_type         TEXT NOT NULL,
    event_count         INTEGER NOT NULL,
    avg_magnitude       DOUBLE PRECISION,
    max_magnitude       DOUBLE PRECISION,
    avg_depth_km        DOUBLE PRECISION,
    shallow_event_count INTEGER NOT NULL DEFAULT 0,
    tsunami_count       INTEGER NOT NULL DEFAULT 0,
    avg_significance    DOUBLE PRECISION,
    updated_at_utc      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agg_geo_count ON agg_geography_summary (event_count DESC);

-- 8. Persistent Pipeline Run Audit Table
CREATE TABLE IF NOT EXISTS pipeline_run_audit (
    run_id                  TEXT PRIMARY KEY,
    window_start_utc        TIMESTAMPTZ NOT NULL,
    window_end_utc          TIMESTAMPTZ NOT NULL,
    raw_count               INTEGER NOT NULL,
    clean_count             INTEGER NOT NULL,
    rejected_count          INTEGER NOT NULL,
    loaded_count            INTEGER NOT NULL DEFAULT 0,
    chunks_fetched          INTEGER NOT NULL DEFAULT 0,
    boundary_dedup_dropped  INTEGER NOT NULL DEFAULT 0,
    execution_duration_sec  DOUBLE PRECISION NOT NULL,
    status                  TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'PARTIAL')),
    notes                   TEXT,
    executed_at_utc         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_executed_at ON pipeline_run_audit (executed_at_utc DESC);
