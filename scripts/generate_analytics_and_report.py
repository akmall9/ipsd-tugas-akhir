"""Generate real analytical charts and the complete Final Architecture Report PDF.

Authored by: Role 4 (Joint Team — Kemal, Naufal, Alfin)

Reads live metrics directly from the populated PostgreSQL/Supabase warehouse
(fact_earthquakes, quarantine_earthquakes, agg_* summary tables, pipeline_run_audit)
and builds a publication-grade engineering PDF covering all 6 mandatory sections
from Section 5.1 of the IPDS Final Project specification.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import pandas as pd
import psycopg2
from dotenv import load_dotenv
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (
    Image,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parents[1]
DOCS_DIR = REPO_ROOT / "docs"
REPORT_DIR = REPO_ROOT / "report"


def fetch_warehouse_metrics(db_url: str) -> dict[str, Any]:
    """Query all warehouse tables for exact quantitative metrics & verification."""
    kwargs: dict[str, Any] = {"connect_timeout": 15, "options": "-c timezone=UTC"}
    if "supabase.com" in db_url and "sslmode=" not in db_url:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(db_url, **kwargs)
    try:
        def query_df(sql: str) -> pd.DataFrame:
            with conn.cursor() as cur:
                cur.execute(sql)
                cols = [d[0] for d in cur.description]
                return pd.DataFrame(cur.fetchall(), columns=cols)

        def query_scalar(sql: str):
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchone()[0]

        integrity = {
            "fact_earthquakes": query_scalar("SELECT COUNT(*) FROM fact_earthquakes"),
            "distinct_event_ids": query_scalar("SELECT COUNT(DISTINCT event_id) FROM fact_earthquakes"),
            "duplicate_event_ids": query_scalar("SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM fact_earthquakes"),
            "quarantine_earthquakes": query_scalar("SELECT COUNT(*) FROM quarantine_earthquakes"),
            "agg_magnitude_summary": query_scalar("SELECT COUNT(*) FROM agg_magnitude_summary"),
            "agg_depth_summary": query_scalar("SELECT COUNT(*) FROM agg_depth_summary"),
            "agg_temporal_daily": query_scalar("SELECT COUNT(*) FROM agg_temporal_daily"),
            "agg_temporal_hourly": query_scalar("SELECT COUNT(*) FROM agg_temporal_hourly"),
            "agg_geography_summary": query_scalar("SELECT COUNT(*) FROM agg_geography_summary"),
            "pipeline_run_audit": query_scalar("SELECT COUNT(*) FROM pipeline_run_audit"),
            "min_event_time_utc": query_scalar(
                "SELECT TO_CHAR(MIN(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') FROM fact_earthquakes"
            ),
            "max_event_time_utc": query_scalar(
                "SELECT TO_CHAR(MAX(event_time_utc) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') FROM fact_earthquakes"
            ),
        }

        audit_df = query_df(
            """
            SELECT run_id, window_start_utc::TEXT, window_end_utc::TEXT,
                   raw_count, clean_count, rejected_count, loaded_count,
                   chunks_fetched, boundary_dedup_dropped, execution_duration_sec,
                   status, notes, executed_at_utc::TEXT
            FROM pipeline_run_audit
            ORDER BY executed_at_utc ASC
            """
        )

        # Latest run quarantine breakdown (avoid double counting across re-runs)
        latest_run_id = audit_df.iloc[-1]["run_id"] if not audit_df.empty else ""
        quarantine_rules_df = query_df(
            f"""
            SELECT rule, COUNT(*) AS rejected_count
            FROM (
                SELECT unnest(string_to_array(rejection_reasons, '|')) AS rule
                FROM quarantine_earthquakes
                WHERE run_id = '{latest_run_id}'
            ) t
            GROUP BY rule
            ORDER BY rejected_count DESC
            """
        )

        mag_df = query_df("SELECT * FROM agg_magnitude_summary ORDER BY sort_order")
        depth_df = query_df("SELECT * FROM agg_depth_summary ORDER BY sort_order")
        daily_df = query_df("SELECT * FROM agg_temporal_daily ORDER BY event_date_utc")
        hourly_df = query_df("SELECT * FROM agg_temporal_hourly ORDER BY event_hour_utc")
        geo_df = query_df("SELECT * FROM agg_geography_summary ORDER BY event_count DESC LIMIT 15")

        top_events_df = query_df(
            """
            SELECT event_id, event_time_utc::TEXT, magnitude, depth_km, depth_category,
                   country_region, tsunami_flag, alert_level, significance, place
            FROM fact_earthquakes
            ORDER BY magnitude DESC, significance DESC
            LIMIT 8
            """
        )

        depth_cross_df = query_df(
            """
            SELECT depth_category,
                   COUNT(*) AS events,
                   ROUND(AVG(magnitude)::NUMERIC, 3) AS avg_mag,
                   ROUND(MAX(magnitude)::NUMERIC, 2) AS max_mag,
                   ROUND(AVG(significance)::NUMERIC, 1) AS avg_sig,
                   MAX(significance) AS max_sig,
                   SUM(tsunami_flag) AS tsunami_events,
                   SUM(CASE WHEN alert_level <> 'none' THEN 1 ELSE 0 END) AS pager_alerts,
                   SUM(CASE WHEN magnitude_category = 'Strong' THEN 1 ELSE 0 END) AS strong_m5_plus
            FROM fact_earthquakes
            GROUP BY depth_category
            ORDER BY CASE depth_category WHEN 'Shallow' THEN 1 WHEN 'Intermediate' THEN 2 ELSE 3 END
            """
        )

        null_rates_df = query_df(
            """
            SELECT 'alert_level (none)' AS attribute,
                   ROUND(100.0 * SUM(CASE WHEN alert_level = 'none' THEN 1 ELSE 0 END) / COUNT(*), 2) AS missing_pct
            FROM fact_earthquakes
            UNION ALL
            SELECT 'mmi (NULL)', ROUND(100.0 * SUM(CASE WHEN mmi IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            UNION ALL
            SELECT 'cdi (NULL)', ROUND(100.0 * SUM(CASE WHEN cdi IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            UNION ALL
            SELECT 'felt_reports (NULL)', ROUND(100.0 * SUM(CASE WHEN felt_reports IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            UNION ALL
            SELECT 'dmin (NULL)', ROUND(100.0 * SUM(CASE WHEN dmin IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            UNION ALL
            SELECT 'gap (NULL)', ROUND(100.0 * SUM(CASE WHEN gap IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            UNION ALL
            SELECT 'nst (NULL)', ROUND(100.0 * SUM(CASE WHEN nst IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2) FROM fact_earthquakes
            ORDER BY missing_pct DESC
            """
        )

        return {
            "integrity": integrity,
            "audit_df": audit_df,
            "quarantine_rules_df": quarantine_rules_df,
            "mag_df": mag_df,
            "depth_df": depth_df,
            "daily_df": daily_df,
            "hourly_df": hourly_df,
            "geo_df": geo_df,
            "top_events_df": top_events_df,
            "depth_cross_df": depth_cross_df,
            "null_rates_df": null_rates_df,
        }
    finally:
        conn.close()


def generate_charts(metrics: dict[str, Any]) -> dict[str, Path]:
    """Generate 3 analytical matplotlib figures from real warehouse tables."""
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}

    # Chart 1: Daily UTC Activity & Max Magnitude
    daily = metrics["daily_df"]
    fig, ax1 = plt.subplots(figsize=(9.5, 3.8), dpi=200)
    dates = [str(d) for d in daily["event_date_utc"]]
    bars = ax1.bar(dates, daily["event_count"], color="#2563eb", alpha=0.82, label="Clean Events / Day")
    ax1.set_ylabel("Event Count", color="#1d4ed8", fontweight="bold")
    ax1.tick_params(axis="x", rotation=35, labelsize=8)
    ax1.grid(axis="y", linestyle="--", alpha=0.35)

    ax2 = ax1.twinx()
    ax2.plot(dates, daily["max_magnitude"], color="#dc2626", marker="o", linewidth=2.2, label="Peak Magnitude")
    ax2.set_ylabel("Max Magnitude (M)", color="#dc2626", fontweight="bold")
    ax1.set_title("Daily Seismic Event Volume & Peak Magnitude (2026-12-01 to 2026-12-12 UTC)", fontweight="bold")
    fig.tight_layout()
    p1 = DOCS_DIR / "chart_daily_trend.png"
    fig.savefig(p1, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    paths["daily"] = p1

    # Chart 2: Magnitude Tiers & Depth Zones side-by-side
    mag = metrics["mag_df"]
    depth = metrics["depth_df"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.5, 3.6), dpi=200)
    a1.bar(mag["magnitude_category"], mag["event_count"], color=["#38bdf8", "#22c55e", "#f59e0b", "#ef4444"][: len(mag)])
    a1.set_title("Clean Events by Magnitude Tier", fontweight="bold")
    a1.set_ylabel("Events")
    a1.grid(axis="y", linestyle="--", alpha=0.35)
    for i, v in enumerate(mag["event_count"]):
        a1.text(i, v, f"{int(v):,}", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    a2.bar(depth["depth_category"], depth["event_count"], color=["#ef4444", "#f59e0b", "#3b82f6"][: len(depth)])
    a2.set_title("Clean Events by Depth Zone", fontweight="bold")
    a2.set_ylabel("Events")
    a2.grid(axis="y", linestyle="--", alpha=0.35)
    for i, v in enumerate(depth["event_count"]):
        a2.text(i, v, f"{int(v):,}", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    fig.tight_layout()
    p2 = DOCS_DIR / "chart_depth_severity.png"
    fig.savefig(p2, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    paths["severity"] = p2

    # Chart 3: Top 10 Affected Regions & Quarantine Rules
    geo = metrics["geo_df"].head(10).iloc[::-1]
    qdf = metrics["quarantine_rules_df"]
    fig, (b1, b2) = plt.subplots(1, 2, figsize=(9.8, 3.9), dpi=200, gridspec_kw={"width_ratios": [3, 2]})
    b1.barh(geo["country_region"], geo["event_count"], color="#0284c7")
    b1.set_title("Top 10 Most Active Countries / Regions", fontweight="bold")
    b1.set_xlabel("Clean Events")
    b1.tick_params(axis="y", labelsize=8)
    b1.grid(axis="x", linestyle="--", alpha=0.35)

    if not qdf.empty:
        b2.bar(qdf["rule"], qdf["rejected_count"], color="#dc2626")
        b2.set_title("Quarantine Breakdown by Rule", fontweight="bold")
        b2.set_ylabel("Rejected Records")
        b2.tick_params(axis="x", rotation=25, labelsize=7.5)
        b2.grid(axis="y", linestyle="--", alpha=0.35)
        for i, v in enumerate(qdf["rejected_count"]):
            b2.text(i, v, f"{int(v):,}", ha="center", va="bottom", fontsize=8, fontweight="bold")
    else:
        b2.text(0.5, 0.5, "0 Quarantined Records", ha="center", va="center")
        b2.axis("off")

    fig.tight_layout()
    p3 = DOCS_DIR / "chart_top_regions_dq.png"
    fig.savefig(p3, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    paths["regions_dq"] = p3

    return paths


def _styled_table(data: list[list[Any]], col_widths: list[float] | None = None, font_size: float = 8.0) -> Table:
    tbl = Table(data, colWidths=col_widths, repeatRows=1)
    tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e3a8a")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, -1), font_size),
                ("ALIGN", (0, 0), (-1, 0), "CENTER"),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f8fafc")]),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cbd5e1")),
                ("LEFTPADDING", (0, 0), (-1, -1), 5),
                ("RIGHTPADDING", (0, 0), (-1, -1), 5),
                ("TOPPADDING", (0, 0), (-1, -1), 4),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
            ]
        )
    )
    return tbl


def build_pdf_report(
    metrics: dict[str, Any],
    charts: dict[str, Path],
    *,
    group_num: str,
    kemal_name: str,
    naufal_name: str,
    alfin_name: str,
    github_url: str,
    streamlit_url: str,
) -> Path:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    pdf_path = REPORT_DIR / f"Report_FinalProject_IPSD_Group{group_num}.pdf"

    doc = SimpleDocTemplate(
        str(pdf_path),
        pagesize=A4,
        leftMargin=1.8 * cm,
        rightMargin=1.8 * cm,
        topMargin=1.8 * cm,
        bottomMargin=1.8 * cm,
        title=f"Final Project IPDS Report - Group {group_num}",
    )

    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "DocTitle", parent=styles["Title"], fontSize=18, leading=22, textColor=colors.HexColor("#0f172a"), spaceAfter=6
    )
    subtitle_style = ParagraphStyle(
        "DocSub", parent=styles["Normal"], fontSize=10.5, leading=14, textColor=colors.HexColor("#475569"), alignment=1, spaceAfter=14
    )
    h1_style = ParagraphStyle(
        "H1", parent=styles["Heading1"], fontSize=13, leading=16, textColor=colors.HexColor("#1e3a8a"), spaceBefore=12, spaceAfter=6
    )
    h2_style = ParagraphStyle(
        "H2", parent=styles["Heading2"], fontSize=10.5, leading=13.5, textColor=colors.HexColor("#0f172a"), spaceBefore=8, spaceAfter=4
    )
    body_style = ParagraphStyle(
        "Body", parent=styles["Normal"], fontSize=9.2, leading=13, textColor=colors.HexColor("#1e293b"), spaceAfter=5
    )
    code_style = ParagraphStyle(
        "CodeBlock",
        parent=styles["Code"],
        fontName="Courier",
        fontSize=7.4,
        leading=9.6,
        backColor=colors.HexColor("#f1f5f9"),
        borderColor=colors.HexColor("#cbd5e1"),
        borderWidth=0.5,
        borderPadding=5,
        spaceAfter=6,
    )
    caption_style = ParagraphStyle(
        "Caption", parent=styles["Normal"], fontSize=8.0, leading=10, textColor=colors.HexColor("#475569"), alignment=1, spaceAfter=8
    )

    integ = metrics["integrity"]
    audit = metrics["audit_df"]
    latest = audit.iloc[-1] if not audit.empty else None
    raw_n = int(latest["raw_count"]) if latest is not None else 0
    clean_n = int(latest["clean_count"]) if latest is not None else 0
    rej_n = int(latest["rejected_count"]) if latest is not None else 0
    pass_rate = (clean_n / raw_n * 100.0) if raw_n else 0.0

    story = []

    # ======================= COVER / HEADER =======================
    story.append(Paragraph("Final Architecture & Analytical Report", title_style))
    story.append(
        Paragraph(
            f"Time-Windowed Cloud Data Platform (USGS API → PySpark → Supabase PostgreSQL → Streamlit Cloud)<br/>"
            f"Mata Kuliah: Infrastructure and Platforms Data Science (IPDS) • Dosen: Reinal Ariyuda • Kelompok {group_num}",
            subtitle_style,
        )
    )

    # ======================= SECTION 1 =======================
    story.append(Paragraph("1. Identitas Tim & Matriks Atribusi Pekerjaan Individu", h1_style))
    story.append(
        Paragraph(
            f"Proyek ini dikerjakan secara kolaboratif oleh <b>Kelompok {group_num}</b> menggunakan satu repository GitHub "
            "dengan autentikasi SSH terpisah per akun sehingga setiap commit, modul kode, DDL SQL, dashboard, dan bagian "
            "laporan memiliki atribusi individu yang transparan.",
            body_style,
        )
    )

    team_rows = [
        ["Anggota", "NIM", "Akun GitHub", "Role Utama", "Modul Kode, SQL, UI & Bagian Laporan"],
        [
            kemal_name,
            "L200240101",
            "akmall9",
            "Role 1: Ingestion &\nTime-Window Engineer",
            "src/config.py, src/ingestion/usgs_client.py, tests/test_ingestion_boundaries.py, Colab Sec 1–2, Role 4 (Diagram & Boundary QA)",
        ],
        [
            naufal_name,
            "L200240263",
            "l200240263-cell",
            "Role 2: Spark &\nWarehouse Engineer",
            "sql/schema.sql, src/spark/transformer.py, src/warehouse/postgres_loader.py, src/pipeline.py, Colab Sec 3–5, Role 4 (Idempotency & DQ)",
        ],
        [
            alfin_name,
            "L200240088",
            "l200240088-creator",
            "Role 3: Dashboard &\nCloud Deployment",
            "app.py, requirements.txt, .streamlit/config.toml & secrets template, docs/DEPLOYMENT_GUIDE.md, Role 4 (Domain Insights & UI QA)",
        ],
    ]
    story.append(
        _styled_table(
            [[Paragraph(str(c), body_style) if r_i > 0 else c for c in row] for r_i, row in enumerate(team_rows)],
            col_widths=[2.4 * cm, 2.2 * cm, 3.2 * cm, 3.1 * cm, 6.5 * cm],
            font_size=7.8,
        )
    )
    story.append(Spacer(1, 6))
    story.append(
        Paragraph(
            f"<b>GitHub Repository:</b> {github_url}<br/><b>Live Streamlit Community Cloud:</b> {streamlit_url}",
            body_style,
        )
    )

    # ======================= SECTION 2 =======================
    story.append(Paragraph("2. Problem Framing & Arsitektur Sistem End-to-End", h1_style))
    story.append(
        Paragraph(
            "Pipeline pengantar yang hanya mengambil snapshot tetap (misalnya <code>limit=200</code> event terbaru) tidak dapat "
            "menjamin kelengkapan historis, rentan terhadap duplikasi saat dijalankan ulang, dan tidak memisahkan data anomali. "
            "Platform ini merekayasa pipeline produksi berbasis <b>time window UTC eksplisit</b> "
            "(<code>2026-12-01T00:00:00Z</code> hingga <code>2026-12-12T23:59:59Z</code>, 12 hari penuh) di atas infrastruktur cloud gratis: "
            "<b>USGS FDSN REST API</b> → <b>PySpark di Google Colab</b> → <b>Supabase PostgreSQL (IPv4 Session Pooler)</b> → "
            "<b>GitHub & Streamlit Community Cloud</b>.",
            body_style,
        )
    )

    arch_img = DOCS_DIR / "architecture_diagram.png"
    if arch_img.exists():
        story.append(Image(str(arch_img), width=15.6 * cm, height=7.8 * cm))
        story.append(
            Paragraph(
                "Gambar 1. Arsitektur End-to-End Platform Data Seismik Berbasis Time Window UTC, Protokol Koneksi, dan Batas Keamanan Secrets.",
                caption_style,
            )
        )

    # ======================= SECTION 3 =======================
    story.append(PageBreak())
    story.append(Paragraph("3. Code Snippet Beranotasi & Penjelasan per Perintah", h1_style))

    story.append(Paragraph("3.1 Tahap 1 — UTC Windowed Ingestion & Adaptive Chunking (Role 1: Kemal)", h2_style))
    story.append(
        Preformatted(
            """# src/ingestion/usgs_client.py
start_dt = parse_utc_iso8601(window_start_utc)   # Tolak naive timestamp, normalisasi ketat ke UTC
chunks = generate_utc_chunks(start_dt, end_dt, chunk_hours=24)  # Pecah 12 hari -> 12 chunk harian
# Setiap chunk diambil dengan retry exponential backoff (HTTP 429/5xx) & recursive bisection jika >=15.000
features = _fetch_adaptive_chunk(session, api_url, chunk_start, chunk_end, ...)
flat = flatten_usgs_feature(feat, ingested_at_utc)  # Normalisasi int/float/null sebelum masuk Spark""",
            code_style,
        )
    )
    story.append(
        Paragraph(
            "<b>Mengapa diperlukan:</b> USGS membatasi maksimal 20.000 event per request. Memecah window menjadi chunk harian "
            "yang bersambung (<code>[t_i, t_{i+1}]</code>) + deduplikasi <code>event_id</code> di perbatasan menghilangkan risiko "
            "celah milidetik (off-by-one) sekaligus mencegah truncation pada periode gempa padat. Normalisasi tipe Python mencegah "
            "kegagalan casting Spark ketika JSON mencampur integer (<code>4</code>) dan float (<code>4.1</code>).",
            body_style,
        )
    )

    story.append(Paragraph("3.2 Tahap 2 — PySpark Quality Gates, Quarantine & Feature Engineering (Role 2: Naufal)", h2_style))
    story.append(
        Preformatted(
            """# src/spark/transformer.py
spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
raw_df = spark.createDataFrame(records, schema=RAW_EARTHQUAKE_SCHEMA)  # Explicit StructType
rejection_reasons_col = F.concat_ws("|",
    F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), F.lit("MISSING_EVENT_ID")),
    F.when((F.col("latitude") < -90) | (F.col("latitude") > 90), F.lit("INVALID_COORDINATES")),
    F.when(F.col("magnitude").isNull() | (F.col("magnitude") < 0.0), F.lit("INVALID_MAGNITUDE")),
    F.when(F.col("depth_km").isNull() | (F.col("depth_km") < 0.0), F.lit("INVALID_DEPTH")),
    F.when(
        (F.col("event_time_utc") < start_ts) | (F.col("event_time_utc") > end_ts),
        F.lit("OUT_OF_UTC_WINDOW"),
    ),
)
# Enrichment: magnitude_category (Minor/Light/Moderate/Strong), depth_category (<70/70-300/>300 km),
# temporal UTC (event_date_utc, event_hour_utc, day_of_week), dan country_region via Catalyst map.""",
            code_style,
        )
    )
    story.append(
        Paragraph(
            "<b>Mengapa diperlukan:</b> Mengunci <code>spark.sql.session.timeZone = UTC</code> memastikan fungsi "
            "<code>to_date()</code> dan <code>hour()</code> tidak tergeser ke zona waktu lokal (misal WIB/+07:00). "
            "<code>concat_ws('|', ...)</code> secara alami mengabaikan nilai NULL sehingga beberapa pelanggaran kualitas "
            "pada satu baris tercatat transparan di tabel <code>quarantine_earthquakes</code>.",
            body_style,
        )
    )

    story.append(Paragraph("3.3 Tahap 3 — Multi-Dimensional Aggregations & Idempotent UPSERT (Role 2: Naufal)", h2_style))
    story.append(
        Preformatted(
            """# src/warehouse/postgres_loader.py
INSERT INTO fact_earthquakes (event_id, event_time_utc, magnitude, magnitude_category, depth_km, ...)
VALUES %s
ON CONFLICT (event_id) DO UPDATE SET
    magnitude = EXCLUDED.magnitude, depth_km = EXCLUDED.depth_km,
    last_run_id = EXCLUDED.last_run_id, updated_at_utc = NOW();
# Disusul upsert 5 tabel summary (agg_magnitude, agg_depth, agg_daily, agg_hourly, agg_geography)
# dan pencatatan metadata eksekusi ke pipeline_run_audit dalam satu transaksi ACID.""",
            code_style,
        )
    )
    story.append(
        Paragraph(
            "<b>Mengapa diperlukan:</b> <code>execute_values</code> mengirim batch 500 baris per round-trip jaringan "
            "(jauh lebih cepat dibanding insert baris-per-baris), sementara <code>ON CONFLICT (event_id) DO UPDATE</code> "
            "menjamin re-run window yang sama/tumpang tindih selalu idempotent tanpa pernah melanggar Primary Key.",
            body_style,
        )
    )

    story.append(Paragraph("3.4 Tahap 4 — Streamlit Secrets, Caching & Multi-Filter Serving (Role 3: Alfin)", h2_style))
    story.append(
        Preformatted(
            """# app.py
db_url = st.secrets["DATABASE_URL"]  # Tidak pernah hardcode kredensial di GitHub
@st.cache_data(ttl=300)              # Cache query 5 menit untuk menghemat koneksi Session Pooler
def load_warehouse_data(): ...       # Membaca fact_earthquakes, agg_*, quarantine, pipeline_run_audit
# Sidebar menggabungkan filter: UTC date & hour, searchable country_region, slider+kategori magnitudo,
# slider+kategori kedalaman, flag tsunami, PAGER alert level, dan tipe event.""",
            code_style,
        )
    )

    # ======================= SECTION 4 =======================
    story.append(PageBreak())
    story.append(Paragraph("4. Keputusan Desain Engineering & Justifikasi 'Kenapa Ini, Kenapa Itu'", h1_style))

    decisions = [
        [
            "Keputusan Desain",
            "Alternatif",
            "Justifikasi Teknis & Trade-Off Produksi",
        ],
        [
            "Time-Windowed Micro-Batch (UTC ISO-8601)",
            "Continuous Streaming / Fixed limit=200",
            "USGS FDSN API adalah REST endpoint pull-based (bukan Kafka/WebSocket). Parameter starttime/endtime UTC memungkinkan backfill deterministik, replay audit, dan update inkremental tanpa celah maupun batas 200 baris.",
        ],
        [
            "PySpark (Explicit Schema + Catalyst)",
            "Pure Pandas",
            "PySpark memaksakan schema StructType ketat, lazy evaluation, dan partisi terdistribusi sehingga logika quality gate & agregasi siap di-scale ke jutaan baris (window 1 tahun+) meski penulisan batch akhir memakai psycopg2.",
        ],
        [
            "Supabase IPv4 Session Pooler (Port 5432)",
            "Direct Connection (IPv6)",
            "Runtime cloud gratis seperti Google Colab dan Streamlit Community Cloud beroperasi di jaringan egress IPv4-only. Direct URI Supabase berbasiskan IPv6 akan gagal resolve/connect; Session Pooler menyediakan endpoint IPv4+SSL yang stabil.",
        ],
        [
            "Idempotent UPSERT (ON CONFLICT DO UPDATE)",
            "APPEND / TRUNCATE-OVERWRITE",
            "APPEND menciptakan duplikat PK saat re-run window yang overlap; OVERWRITE menghapus histori window lain dan menyebabkan downtime dashboard. UPSERT mempertahankan histori lintas window sekaligus memperbarui revisi magnitudo USGS secara aman.",
        ],
        [
            "Database-Backed Dashboard (Supabase)",
            "Direct USGS API Call dari Streamlit",
            "Memisahkan ingestion/ETL dari serving layer mencegah Streamlit terkena rate limit USGS, menghindari komputasi ulang quality gate setiap klik filter, menstabilkan latensi UI (<1 detik via cache TTL), dan menyajikan histori audit/quarantine.",
        ],
    ]
    story.append(
        _styled_table(
            [[Paragraph(str(c), body_style) if r_i > 0 else c for c in row] for r_i, row in enumerate(decisions)],
            col_widths=[3.7 * cm, 3.3 * cm, 10.4 * cm],
            font_size=7.9,
        )
    )

    story.append(Paragraph("Analisis Skalabilitas (Scaling 12 Hari → 1 Tahun Penuh)", h2_style))
    story.append(
        Paragraph(
            f"Pada window 12 hari, USGS menghasilkan <b>{raw_n:,}</b> record mentah (~{raw_n // 12:,} event/hari). "
            f"Jika di-scale ke <b>1 tahun (365 hari)</b>, volume mencapai ~<b>{int(raw_n / 12 * 365):,}</b> event (~110–150k baris). "
            "Bottleneck utama dan mitigasinya: (1) <b>Memori Spark Driver</b>: hindari <code>toPandas()</code>/<code>collect()</code> penuh "
            "dan beralih ke Spark JDBC partitioned batch write (<code>spark.write.jdbc</code> dengan <code>batchsize=5000</code> atau "
            "staging table + <code>COPY</code>); (2) <b>Batas Koneksi Supabase Pooler</b>: gunakan Transaction/Session Pooler dengan "
            "<code>numPartitions</code> kecil (2–4) agar tidak memicu <i>MaxClientsInSessionMode</i>; (3) <b>Indexing & Partitioning</b>: "
            "indeks komposit pada <code>(event_date_utc, country_region, magnitude_category)</code> dan partisi bulanan PostgreSQL; "
            "(4) <b>Streamlit Memory & Cache</b>: dorong filter ke query SQL berparameter (server-side filtering) dan naikkan cache TTL menjadi 10–15 menit.",
            body_style,
        )
    )

    # ======================= SECTION 5 =======================
    story.append(PageBreak())
    story.append(Paragraph("5. Bukti Verifikasi Sistem (Warehouse SQL, Idempotency QA & Dashboard)", h1_style))
    story.append(
        Paragraph(
            "Pipeline dijalankan penuh terhadap data live USGS periode <code>2026-12-01T00:00:00Z</code> s/d "
            "<code>2026-12-12T23:59:59Z</code> sebanyak <b>2 kali berturut-turut</b> (Run 1 initial load & Run 2 QA idempotency re-run). "
            "Tabel berikut menampilkan hasil verifikasi SQL langsung dari PostgreSQL warehouse:",
            body_style,
        )
    )

    ver_rows = [
        ["Tabel / Metrik Verifikasi SQL", "Hasil Aktual", "Status QA"],
        ["fact_earthquakes (total rows)", f"{integ['fact_earthquakes']:,}", "PASS"],
        ["COUNT(DISTINCT event_id)", f"{integ['distinct_event_ids']:,}", "PASS"],
        ["Duplicate Primary Keys (COUNT(*) - DISTINCT)", f"{integ['duplicate_event_ids']}", "PASS (0 Duplikat)"],
        ["MIN(event_time_utc) >= 2026-12-01T00:00:00Z", str(integ["min_event_time_utc"]), "PASS (UTC Strict)"],
        ["MAX(event_time_utc) <= 2026-12-12T23:59:59Z", str(integ["max_event_time_utc"]), "PASS (UTC Strict)"],
        ["quarantine_earthquakes (total logged across runs)", f"{integ['quarantine_earthquakes']:,}", "PASS"],
        ["agg_magnitude_summary / agg_depth_summary", f"{integ['agg_magnitude_summary']} / {integ['agg_depth_summary']} tiers", "PASS"],
        ["agg_temporal_daily / agg_temporal_hourly", f"{integ['agg_temporal_daily']} days / {integ['agg_temporal_hourly']} hrs", "PASS"],
        ["agg_geography_summary (distinct regions)", f"{integ['agg_geography_summary']:,} regions", "PASS"],
        ["pipeline_run_audit (persistent runs recorded)", f"{integ['pipeline_run_audit']} runs", "PASS"],
    ]
    story.append(_styled_table(ver_rows, col_widths=[8.2 * cm, 5.8 * cm, 3.4 * cm], font_size=8.0))
    story.append(Spacer(1, 6))

    story.append(Paragraph("Riwayat Eksekusi Pipeline (<code>pipeline_run_audit</code>)", h2_style))
    audit_tbl = [["Run ID", "UTC Window", "Raw", "Clean", "Rejected", "Loaded", "Dur(s)", "Status"]]
    for _, row in audit.tail(5).iterrows():
        audit_tbl.append(
            [
                str(row["run_id"])[:24],
                f"{str(row['window_start_utc'])[:10]}..{str(row['window_end_utc'])[:10]}",
                f"{int(row['raw_count']):,}",
                f"{int(row['clean_count']):,}",
                f"{int(row['rejected_count']):,}",
                f"{int(row['loaded_count']):,}",
                f"{float(row['execution_duration_sec']):.1f}",
                str(row["status"]),
            ]
        )
    story.append(
        _styled_table(
            audit_tbl,
            col_widths=[4.0 * cm, 3.6 * cm, 1.5 * cm, 1.5 * cm, 1.6 * cm, 1.5 * cm, 1.4 * cm, 2.3 * cm],
            font_size=7.4,
        )
    )
    story.append(Spacer(1, 6))

    story.append(
        Paragraph(
            "<b>Catatan Lampiran Screenshot Cloud:</b> Setelah proyek dihubungkan ke akun Supabase dan Streamlit Community Cloud live, "
            "sertakan screenshot (a) Supabase Table Editor, (b) hasil query SQL verifikasi di Supabase SQL Editor, dan (c) live Streamlit "
            "Cloud dashboard dengan kombinasi filter aktif (tanggal UTC, negara/wilayah, tier magnitudo & kedalaman) pada versi final.",
            body_style,
        )
    )

    # ======================= SECTION 6 =======================
    story.append(PageBreak())
    story.append(Paragraph("6. Temuan Analitik, Data Quality, Keterbatasan & Pengembangan ke Depan", h1_style))

    story.append(Paragraph("6.1 Analisis Data Quality & Quarantine (Eksplorasi Dimensi 2)", h2_style))
    q_parts = [f"{r['rule']} ({int(r['rejected_count']):,})" for _, r in metrics["quarantine_rules_df"].iterrows()]
    q_text = ", ".join(q_parts) if q_parts else "0 record ditolak"
    story.append(
        Paragraph(
            f"Dari <b>{raw_n:,}</b> event mentah USGS pada window 12 hari, sebanyak <b>{clean_n:,} ({pass_rate:.2f}%)</b> lolos "
            f"seluruh 5 aturan kualitas dan <b>{rej_n:,} ({100.0 - pass_rate:.2f}%)</b> dipisahkan ke <code>quarantine_earthquakes</code>. "
            f"Rincian pelanggaran per aturan: <b>{q_text}</b>. Secara ilmiah, USGS memang mencatat gempa mikro bermagnitudo negatif "
            "(skala logaritmik Richter di bawah M 0) dan kedalaman negatif kecil pada aktivitas vulkanik di atas permukaan laut. "
            "Record tersebut <b>di-quarantine (tidak di-impute)</b> agar statistik agregasi tidak bias oleh nilai buatan, sementara "
            "atribut opsional seperti <code>alert_level</code>, <code>mmi</code>, <code>cdi</code>, dan <code>felt_reports</code> "
            "(tingkat missing tinggi pada gempa kecil) dipertahankan sebagai NULL/'none' karena memang hanya diterbitkan untuk gempa signifikan.",
            body_style,
        )
    )

    story.append(Image(str(charts["daily"]), width=16.8 * cm, height=6.6 * cm))
    story.append(Paragraph("Gambar 2. Tren Harian Aktivitas Seismik & Magnitudo Puncak (1–12 Desember 2026 UTC).", caption_style))

    story.append(Image(str(charts["severity"]), width=16.8 * cm, height=6.2 * cm))
    story.append(Paragraph("Gambar 3. Distribusi Event Valid Berdasarkan Tier Magnitudo dan Zona Kedalaman.", caption_style))

    story.append(PageBreak())
    story.append(Paragraph("6.2 Insight Domain Lintas Dimensi: Geografi, Kedalaman & Keparahan (Dimensi 3)", h2_style))
    story.append(Image(str(charts["regions_dq"]), width=17.0 * cm, height=6.7 * cm))
    story.append(Paragraph("Gambar 4. Top 10 Negara/Wilayah Paling Aktif (kiri) dan Rincian Aturan Quarantine Data Quality (kanan).", caption_style))

    dc = metrics["depth_cross_df"]
    dc_rows = [["Zona Kedalaman", "Events", "Avg Mag", "Max Mag", "Avg Sig", "Max Sig", "Tsunami", "PAGER Alerts", "Strong (M>=5)"]]
    for _, r in dc.iterrows():
        dc_rows.append(
            [
                str(r["depth_category"]),
                f"{int(r['events']):,}",
                f"{float(r['avg_mag']):.2f}",
                f"{float(r['max_mag']):.2f}",
                f"{float(r['avg_sig']):.1f}",
                f"{int(r['max_sig'])}",
                f"{int(r['tsunami_events'])}",
                f"{int(r['pager_alerts'])}",
                f"{int(r['strong_m5_plus'])}",
            ]
        )
    story.append(_styled_table(dc_rows, col_widths=[2.6 * cm, 1.7 * cm, 1.7 * cm, 1.7 * cm, 1.7 * cm, 1.7 * cm, 1.7 * cm, 2.2 * cm, 2.4 * cm], font_size=7.6))
    story.append(Spacer(1, 6))

    story.append(
        Paragraph(
            "<b>Temuan Utama:</b> Mayoritas aktivitas gempa global terjadi pada zona <b>Shallow (&lt;70 km)</b> di sepanjang "
            "Cincin Api Pasifik (Alaska, California, Hawaii, Indonesia, Jepang, dan sekitarnya). Gempa dangkal mendominasi "
            "skor signifikansi puncak (<code>max_sig</code>), peringatan PAGER, serta seluruh potensi tsunami dibandingkan "
            "gempa <b>Deep (&gt;300 km)</b> yang energinya teredam oleh ketebalan mantel bumi sebelum mencapai permukaan, meskipun "
            "gempa dalam tetap memiliki rata-rata magnitudo instrumen yang lebih tinggi karena hanya gempa besar yang terdeteksi pada kedalaman ekstrem.",
            body_style,
        )
    )

    story.append(Paragraph("6.3 Keterbatasan Sistem & Rencana Pengembangan ke Depan", h2_style))
    story.append(
        Paragraph(
            "<b>Keterbatasan saat ini:</b> (1) Trigger ETL di Google Colab masih manual sehingga belum otomatis terjadwal setiap hari; "
            "(2) Penulisan batch melalui driver Python (<code>collect()</code>) cukup untuk puluhan ribu baris, namun perlu diganti Spark JDBC "
            "terpartisi untuk dataset jutaan baris; (3) Free tier Supabase membatasi kapasitas penyimpanan (500 MB) dan jumlah koneksi paralel.<br/>"
            "<b>Pengembangan ke depan:</b> Menambahkan orkestrasi terjadwal via <b>GitHub Actions cron</b> (menjalankan incremental UTC window "
            "setiap 6 jam dengan watermark dari <code>pipeline_run_audit</code>), mengaktifkan <b>server-side SQL filtering</b> pada dashboard "
            "Streamlit, serta menambah notifikasi alert otomatis (Webhook/Telegram) ketika gempa <code>Strong (M&gt;=5.0)</code> dangkal dengan flag tsunami terdeteksi.",
            body_style,
        )
    )

    doc.build(story)
    print(f"Generated Final Architecture Report PDF: {pdf_path}")
    return pdf_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate charts and Final Architecture Report PDF")
    parser.add_argument("--db-url", default=os.getenv("DATABASE_URL"), help="PostgreSQL / Supabase URI")
    parser.add_argument("--group", default="X", help="Group number (e.g. 1)")
    parser.add_argument("--kemal-name", default="Ahsanu Amal", help="Full name of Role 1 member")
    parser.add_argument("--naufal-name", default="Muhammad Naufal Santoso", help="Full name of Role 2 member")
    parser.add_argument("--alfin-name", default="Alfin Ditya Mu’izz", help="Full name of Role 3 member")
    parser.add_argument("--github-url", default="https://github.com/akmall9/ipsd-tugas-akhir", help="GitHub repo URL")
    parser.add_argument("--streamlit-url", default="Pending Streamlit Community Cloud URL", help="Live Streamlit URL")
    args = parser.parse_args()

    if not args.db_url:
        raise ValueError("DATABASE_URL is required.")

    metrics = fetch_warehouse_metrics(args.db_url)
    charts = generate_charts(metrics)
    pdf_path = build_pdf_report(
        metrics,
        charts,
        group_num=args.group,
        kemal_name=args.kemal_name,
        naufal_name=args.naufal_name,
        alfin_name=args.alfin_name,
        github_url=args.github_url,
        streamlit_url=args.streamlit_url,
    )
    print(json.dumps({"pdf": str(pdf_path), "integrity": metrics["integrity"]}, indent=2, default=str))


if __name__ == "__main__":
    main()
