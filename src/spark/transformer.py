"""PySpark Quality Gates, Feature Engineering, and Multi-Dimensional Aggregations.

Authored by: Naufal (l200240263-cell / L200240263) - Role 2: Spark & Warehouse Engineer

Design highlights:
- Strict explicit StructType schema (zero inference overhead or silent drift).
- Spark session pinned to UTC (`spark.sql.session.timeZone = UTC`) so temporal
  extractions never drift with the host OS timezone.
- Deterministic 5-rule Data Quality Gate separating clean records from
  quarantined records with explicit pipe-delimited rejection reasons.
- Pure Spark SQL Catalyst expressions for magnitude tiers, depth zones,
  temporal UTC dimensions, and normalized country/region geography parsing.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

RAW_EARTHQUAKE_SCHEMA = StructType(
    [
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
    ]
)

US_STATE_MAP: dict[str, str] = {
    "AK": "Alaska, USA",
    "AL": "Alabama, USA",
    "AR": "Arkansas, USA",
    "AZ": "Arizona, USA",
    "CA": "California, USA",
    "CO": "Colorado, USA",
    "CT": "Connecticut, USA",
    "DE": "Delaware, USA",
    "FL": "Florida, USA",
    "GA": "Georgia, USA",
    "HI": "Hawaii, USA",
    "IA": "Iowa, USA",
    "ID": "Idaho, USA",
    "IL": "Illinois, USA",
    "IN": "Indiana, USA",
    "KS": "Kansas, USA",
    "KY": "Kentucky, USA",
    "LA": "Louisiana, USA",
    "MA": "Massachusetts, USA",
    "MD": "Maryland, USA",
    "ME": "Maine, USA",
    "MI": "Michigan, USA",
    "MN": "Minnesota, USA",
    "MO": "Missouri, USA",
    "MS": "Mississippi, USA",
    "MT": "Montana, USA",
    "NC": "North Carolina, USA",
    "ND": "North Dakota, USA",
    "NE": "Nebraska, USA",
    "NH": "New Hampshire, USA",
    "NJ": "New Jersey, USA",
    "NM": "New Mexico, USA",
    "NV": "Nevada, USA",
    "NY": "New York, USA",
    "OH": "Ohio, USA",
    "OK": "Oklahoma, USA",
    "OR": "Oregon, USA",
    "PA": "Pennsylvania, USA",
    "PR": "Puerto Rico",
    "RI": "Rhode Island, USA",
    "SC": "South Carolina, USA",
    "SD": "South Dakota, USA",
    "TN": "Tennessee, USA",
    "TX": "Texas, USA",
    "UT": "Utah, USA",
    "VA": "Virginia, USA",
    "VI": "U.S. Virgin Islands",
    "VT": "Vermont, USA",
    "WA": "Washington, USA",
    "WI": "Wisconsin, USA",
    "WV": "West Virginia, USA",
    "WY": "Wyoming, USA",
    # Full US state names often emitted directly by USGS
    "Alaska": "Alaska, USA",
    "California": "California, USA",
    "Hawaii": "Hawaii, USA",
    "Nevada": "Nevada, USA",
    "Oklahoma": "Oklahoma, USA",
    "Texas": "Texas, USA",
    "Utah": "Utah, USA",
    "Washington": "Washington, USA",
    "Oregon": "Oregon, USA",
    "Idaho": "Idaho, USA",
    "Montana": "Montana, USA",
    "Wyoming": "Wyoming, USA",
    "New Mexico": "New Mexico, USA",
    "Arizona": "Arizona, USA",
    "Colorado": "Colorado, USA",
    "Kansas": "Kansas, USA",
    "Missouri": "Missouri, USA",
    "Tennessee": "Tennessee, USA",
    "South Carolina": "South Carolina, USA",
    "New Jersey": "New Jersey, USA",
    "New York": "New York, USA",
    "B.C., MX": "Baja California, Mexico",
    "MX": "Mexico",
}


def build_spark_session(app_name: str = "IPDS_TimeWindowed_Earthquake_ETL") -> SparkSession:
    """Create a SparkSession strictly pinned to UTC timezone.

    Uses local[2] to match Google Colab's 2-vCPU free tier and avoid
    thread exhaustion in containerized environments.
    """
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_raw_dataframe(spark: SparkSession, records: list[dict[str, Any]]) -> DataFrame:
    """Construct a Spark DataFrame from normalized Python dicts with explicit schema."""
    return spark.createDataFrame(records, schema=RAW_EARTHQUAKE_SCHEMA)


def apply_quality_gates(
    raw_df: DataFrame,
    window_start_utc: str,
    window_end_utc: str,
) -> tuple[DataFrame, DataFrame]:
    """Validate raw records against 5 explicit data quality rules.

    Rules enforced:
    1. MISSING_EVENT_ID: event_id must be non-null and non-empty.
    2. INVALID_COORDINATES: latitude in [-90, 90] and longitude in [-180, 180].
    3. INVALID_MAGNITUDE: magnitude must be non-null and >= 0.0.
    4. INVALID_DEPTH: depth_km must be non-null and >= 0.0.
    5. OUT_OF_UTC_WINDOW: event_time_utc must lie inclusively within
       [window_start_utc, window_end_utc].

    Returns:
        (clean_df, quarantine_df)
    """
    start_ts = F.to_timestamp(F.lit(window_start_utc))
    end_ts = F.to_timestamp(F.lit(window_end_utc))

    staged = raw_df.withColumn(
        "event_time_utc",
        F.when(F.col("event_time_ms").isNotNull(), (F.col("event_time_ms") / F.lit(1000.0)).cast("timestamp")),
    ).withColumn(
        "updated_time_utc",
        F.when(F.col("updated_time_ms").isNotNull(), (F.col("updated_time_ms") / F.lit(1000.0)).cast("timestamp")),
    )

    rejection_reasons_col = F.concat_ws(
        "|",
        F.when(
            F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
            F.lit("MISSING_EVENT_ID"),
        ),
        F.when(
            F.col("latitude").isNull()
            | F.col("longitude").isNull()
            | (F.col("latitude") < -90.0)
            | (F.col("latitude") > 90.0)
            | (F.col("longitude") < -180.0)
            | (F.col("longitude") > 180.0),
            F.lit("INVALID_COORDINATES"),
        ),
        F.when(
            F.col("magnitude").isNull() | (F.col("magnitude") < 0.0),
            F.lit("INVALID_MAGNITUDE"),
        ),
        F.when(
            F.col("depth_km").isNull() | (F.col("depth_km") < 0.0),
            F.lit("INVALID_DEPTH"),
        ),
        F.when(
            F.col("event_time_utc").isNull()
            | (F.col("event_time_utc") < start_ts)
            | (F.col("event_time_utc") > end_ts),
            F.lit("OUT_OF_UTC_WINDOW"),
        ),
    )

    evaluated = staged.withColumn("rejection_reasons", rejection_reasons_col)

    quarantine_df = (
        evaluated.filter(F.length(F.col("rejection_reasons")) > 0)
        .select(
            "event_id",
            "event_time_ms",
            "magnitude",
            "depth_km",
            "latitude",
            "longitude",
            "place",
            "event_type",
            "rejection_reasons",
            F.to_timestamp(F.col("ingested_at_utc")).alias("ingested_at_utc"),
        )
    )

    # Deduplicate valid rows by event_id keeping the most recently updated snapshot
    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("updated_time_utc").desc_nulls_last(),
        F.col("event_time_utc").desc_nulls_last(),
    )
    clean_df = (
        evaluated.filter(F.length(F.col("rejection_reasons")) == 0)
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "rejection_reasons")
    )

    return clean_df, quarantine_df


def _build_region_column() -> F.Column:
    """Pure Spark SQL Catalyst expression to extract normalized country/region."""
    place_clean = F.trim(F.col("place"))

    # Take suffix after last comma if present, otherwise full place string
    raw_suffix = F.when(
        place_clean.isNotNull() & (place_clean != ""),
        F.when(
            F.instr(place_clean, ",") > 0,
            F.trim(F.element_at(F.split(place_clean, ","), -1)),
        ).otherwise(place_clean),
    )

    # Strip directional prefixes like "off the coast of " or "near the east coast of "
    cleaned_suffix = F.regexp_replace(
        raw_suffix,
        r"(?i)^(north|south|east|west|central|northern|southern|eastern|western|off the coast of|near the coast of|region of)\s+",
        "",
    )
    cleaned_suffix = F.trim(cleaned_suffix)

    # Normalize US state abbreviations & common names using create_map
    map_pairs: list[F.Column] = []
    for k, v in US_STATE_MAP.items():
        map_pairs.extend([F.lit(k), F.lit(v)])
    state_lookup = F.create_map(*map_pairs)

    mapped_suffix = F.coalesce(
        state_lookup[raw_suffix],
        state_lookup[cleaned_suffix],
        F.when(F.length(raw_suffix) > 0, raw_suffix),
    )

    # Coordinate bounding-box fallback when place description is absent
    coord_fallback = (
        F.when(F.col("latitude") > 66.5, F.lit("Arctic Ocean"))
        .when(F.col("latitude") < -60.0, F.lit("Southern Ocean"))
        .when(
            (F.col("longitude") >= 20.0) & (F.col("longitude") <= 120.0) & (F.col("latitude") <= 30.0),
            F.lit("Indian Ocean"),
        )
        .when(
            (F.col("longitude") >= -70.0) & (F.col("longitude") <= 20.0),
            F.lit("Atlantic Ocean"),
        )
        .otherwise(F.lit("Pacific Ocean"))
    )

    return F.coalesce(mapped_suffix, coord_fallback)


def enrich_features(clean_df: DataFrame, run_id: str) -> DataFrame:
    """Apply multi-dimensional feature engineering in PySpark.

    Adds:
    - Severity & physical tiers: magnitude_category, depth_category
    - UTC temporal attributes: event_date_utc, event_hour_utc, day_of_week, day_of_week_num
    - Geographic extraction: country_region, region_type
    - Standardized risk defaults: tsunami_flag (0/1), alert_level ('none' fallback), event_type
    """
    region_col = _build_region_column()

    enriched = (
        clean_df.withColumn(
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
        .withColumn("event_date_utc", F.to_date(F.col("event_time_utc")))
        .withColumn("event_hour_utc", F.hour(F.col("event_time_utc")))
        .withColumn("day_of_week", F.date_format(F.col("event_time_utc"), "EEEE"))
        .withColumn("day_of_week_num", F.dayofweek(F.col("event_time_utc")))
        .withColumn("country_region", region_col)
        .withColumn(
            "region_type",
            F.when(
                F.lower(F.col("country_region")).rlike(
                    r"(ridge|trench|rise|ocean|sea|basin|fracture|strait|gulf|channel|passage|bank|seamount)"
                ),
                F.lit("Oceanic/Ridge"),
            ).otherwise(F.lit("Land/Country")),
        )
        .withColumn(
            "tsunami_flag",
            F.when(F.col("tsunami_flag") == 1, F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn(
            "alert_level",
            F.coalesce(F.lower(F.trim(F.col("alert_level"))), F.lit("none")),
        )
        .withColumn(
            "event_type",
            F.coalesce(F.lower(F.trim(F.col("event_type"))), F.lit("unknown")),
        )
        .withColumn("last_run_id", F.lit(run_id))
        .withColumn("ingested_at_utc", F.to_timestamp(F.col("ingested_at_utc")))
    )

    return enriched.select(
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
    )


def build_summary_tables(enriched_df: DataFrame) -> dict[str, DataFrame]:
    """Compute all 5 pre-aggregated multi-dimensional summary tables in PySpark."""
    agg_magnitude = (
        enriched_df.groupBy("magnitude_category")
        .agg(
            F.count("*").cast("int").alias("event_count"),
            F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 3).alias("max_magnitude"),
            F.round(F.min("magnitude"), 3).alias("min_magnitude"),
            F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
            F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
            F.round(F.avg("significance"), 2).alias("avg_significance"),
        )
        .withColumn(
            "sort_order",
            F.when(F.col("magnitude_category") == "Minor", F.lit(1))
            .when(F.col("magnitude_category") == "Light", F.lit(2))
            .when(F.col("magnitude_category") == "Moderate", F.lit(3))
            .otherwise(F.lit(4)),
        )
        .orderBy("sort_order")
    )

    agg_depth = (
        enriched_df.groupBy("depth_category")
        .agg(
            F.count("*").cast("int").alias("event_count"),
            F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 3).alias("max_magnitude"),
            F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
            F.round(F.min("depth_km"), 3).alias("min_depth_km"),
            F.round(F.max("depth_km"), 3).alias("max_depth_km"),
            F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
            F.round(F.avg("significance"), 2).alias("avg_significance"),
        )
        .withColumn(
            "sort_order",
            F.when(F.col("depth_category") == "Shallow", F.lit(1))
            .when(F.col("depth_category") == "Intermediate", F.lit(2))
            .otherwise(F.lit(3)),
        )
        .orderBy("sort_order")
    )

    agg_daily = (
        enriched_df.groupBy("event_date_utc", "day_of_week")
        .agg(
            F.count("*").cast("int").alias("event_count"),
            F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 3).alias("max_magnitude"),
            F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
            F.sum(F.when(F.col("magnitude_category") == "Strong", 1).otherwise(0))
            .cast("int")
            .alias("strong_event_count"),
            F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
        )
        .orderBy("event_date_utc")
    )

    agg_hourly = (
        enriched_df.groupBy("event_hour_utc")
        .agg(
            F.count("*").cast("int").alias("event_count"),
            F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 3).alias("max_magnitude"),
            F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
        )
        .orderBy("event_hour_utc")
    )

    agg_geography = (
        enriched_df.groupBy("country_region", "region_type")
        .agg(
            F.count("*").cast("int").alias("event_count"),
            F.round(F.avg("magnitude"), 3).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 3).alias("max_magnitude"),
            F.round(F.avg("depth_km"), 3).alias("avg_depth_km"),
            F.sum(F.when(F.col("depth_category") == "Shallow", 1).otherwise(0))
            .cast("int")
            .alias("shallow_event_count"),
            F.sum("tsunami_flag").cast("int").alias("tsunami_count"),
            F.round(F.avg("significance"), 2).alias("avg_significance"),
        )
        .orderBy(F.col("event_count").desc())
    )

    return {
        "agg_magnitude_summary": agg_magnitude,
        "agg_depth_summary": agg_depth,
        "agg_temporal_daily": agg_daily,
        "agg_temporal_hourly": agg_hourly,
        "agg_geography_summary": agg_geography,
    }


def summarize_quarantine_reasons(quarantine_df: DataFrame) -> list[dict[str, Any]]:
    """Quantify how many records failed each individual quality gate rule."""
    exploded = quarantine_df.select(
        F.explode(F.split(F.col("rejection_reasons"), r"\|")).alias("rule")
    )
    rows = exploded.groupBy("rule").count().orderBy(F.col("count").desc()).collect()
    return [{"rule": r["rule"], "count": int(r["count"])} for r in rows]
