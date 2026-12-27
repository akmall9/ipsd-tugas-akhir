"""Generate a crisp end-to-end architecture diagram (docs/architecture_diagram.png)
for the Final Architecture Report (Role 4 - Joint Team).
"""

from __future__ import annotations

from pathlib import Path

import matplotlib.patches as patches
import matplotlib.pyplot as plt

OUTPUT_PATH = Path(__file__).resolve().parents[1] / "docs" / "architecture_diagram.png"


def draw_box(ax, x, y, w, h, title, bullets, facecolor, edgecolor, title_color="#0f172a"):
    box = patches.FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.008,rounding_size=0.015",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=2.0,
    )
    ax.add_patch(box)
    ax.text(
        x + w / 2,
        y + h - 0.025,
        title,
        ha="center",
        va="top",
        fontsize=9.8,
        fontweight="bold",
        color=title_color,
    )
    y_cursor = y + h - 0.11
    for line in bullets:
        if line.startswith("  "):
            txt = f"    {line.strip()}"
            fs = 7.6
            col = "#475569"
        else:
            txt = f"• {line}"
            fs = 8.0
            col = "#1e293b"
        ax.text(x + 0.012, y_cursor, txt, ha="left", va="top", fontsize=fs, color=col)
        y_cursor -= 0.048


def generate_diagram() -> None:
    fig, ax = plt.subplots(figsize=(15, 7.6), dpi=220)
    ax.set_xlim(0, 1.0)
    ax.set_ylim(0, 1.0)
    ax.axis("off")

    # Title banner
    ax.text(
        0.5,
        0.965,
        "End-to-End Architecture: Time-Windowed Cloud Data Platform (IPDS)",
        ha="center",
        va="top",
        fontsize=15.0,
        fontweight="bold",
        color="#0f172a",
    )
    ax.text(
        0.5,
        0.915,
        "USGS REST API (UTC Window)   →   PySpark ETL (Google Colab)   →   Supabase PostgreSQL (IPv4 Session Pooler)   →   Streamlit Community Cloud",
        ha="center",
        va="top",
        fontsize=9.3,
        color="#475569",
    )

    # 4 well-spaced boxes (width 0.185, gap 0.075 between boxes -> room for arrows + labels!)
    box_w = 0.185
    xs = [0.02, 0.278, 0.536, 0.794]

    draw_box(
        ax,
        xs[0],
        0.24,
        box_w,
        0.61,
        "1. UTC Ingestion\n(Role 1: Ahsanu Amal)",
        [
            "USGS FDSN Event API",
            "Explicit UTC ISO-8601:",
            "  2026-12-01..12-12Z",
            "24h UTC chunk slicing",
            "Adaptive bisection",
            "  (<20k ceiling safe)",
            "HTTP 429/5xx backoff",
            "Seam deduplication",
            "GeoJSON flattening",
            "Python type norm.",
        ],
        facecolor="#eff6ff",
        edgecolor="#2563eb",
        title_color="#1d4ed8",
    )

    draw_box(
        ax,
        xs[1],
        0.24,
        box_w,
        0.61,
        "2. PySpark ETL\n(Role 2: M. Naufal S.)",
        [
            "Google Colab Runtime",
            "Session TZ pinned UTC",
            "Explicit StructType",
            "5-Rule Quality Gate:",
            "  clean vs quarantine",
            "Feature Engineering:",
            "  mag & depth tiers",
            "  UTC date / hr / dow",
            "  country/region map",
            "5 Multi-Dim Summaries",
        ],
        facecolor="#fef3c7",
        edgecolor="#d97706",
        title_color="#b45309",
    )

    draw_box(
        ax,
        xs[2],
        0.24,
        box_w,
        0.61,
        "3. Cloud Warehouse\n(Supabase PostgreSQL)",
        [
            "IPv4 Session Pooler",
            "  port 5432, SSL req.",
            "fact_earthquakes (PK)",
            "  ON CONFLICT UPSERT",
            "quarantine_earthquakes",
            "agg_magnitude_summary",
            "agg_depth_summary",
            "agg_temporal_daily/hr",
            "agg_geography_summary",
            "pipeline_run_audit",
        ],
        facecolor="#ecfdf5",
        edgecolor="#059669",
        title_color="#047857",
    )

    draw_box(
        ax,
        xs[3],
        0.24,
        box_w,
        0.61,
        "4. Cloud Dashboard\n(Role 3: Alfin Ditya M.)",
        [
            "GitHub Repo (3 SSH)",
            "Streamlit Cloud Host",
            "TTL Cache (300s)",
            "UTC Date/Hour Filter",
            "Country Multi-Select",
            "Mag & Depth Sliders",
            "Tsunami/Alert Filters",
            "KPI Filtered vs DB",
            "Plotly Charts & Map",
            "Audit & CSV Explorer",
        ],
        facecolor="#f5f3ff",
        edgecolor="#7c3aed",
        title_color="#6d28d9",
    )

    # Arrows cleanly positioned in the 0.073 gaps
    arrow_style = dict(arrowstyle="-|>,head_width=0.35,head_length=0.55", lw=2.2, color="#334155")
    labels = [
        "HTTPS\nREST\nGeoJSON",
        "psycopg2\nIPv4 Pooler\nSSL UPSERT",
        "SQL Read\nIPv4 Pooler\nSSL + Cache",
    ]
    for i, lbl in enumerate(labels):
        x_start = xs[i] + box_w + 0.011
        x_end = xs[i + 1] - 0.011
        x_mid = (x_start + x_end) / 2
        ax.annotate("", xy=(x_end, 0.54), xytext=(x_start, 0.54), arrowprops=arrow_style)
        ax.text(
            x_mid,
            0.575,
            lbl,
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#1e293b",
            bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="#cbd5e1", lw=0.8),
        )

    # Security & Governance Boundary Bar at bottom
    sec_box = patches.FancyBboxPatch(
        (0.02, 0.04),
        0.959,
        0.145,
        boxstyle="round,pad=0.008,rounding_size=0.015",
        facecolor="#f8fafc",
        edgecolor="#64748b",
        linestyle="--",
        linewidth=1.5,
    )
    ax.add_patch(sec_box)
    ax.text(
        0.5,
        0.165,
        "Security, Governance & Quality Assurance Layer (Role 4 — Joint Team: Ahsanu Amal, Muhammad Naufal Santoso, Alfin Ditya Mu’izz)",
        ha="center",
        va="top",
        fontsize=9.5,
        fontweight="bold",
        color="#1e293b",
    )
    ax.text(
        0.5,
        0.122,
        "• Zero hardcoded credentials: Colab Secrets (ETL) & Streamlit Cloud Secrets (Dashboard)    "
        "• Idempotent UPSERT verified: 0 duplicate PKs across re-runs",
        ha="center",
        va="top",
        fontsize=8.2,
        color="#334155",
    )
    ax.text(
        0.5,
        0.082,
        "• Strict UTC session pinning in PySpark & PostgreSQL (no timezone drift)    "
        "• Transparent multi-account Git commits (akmall9, l200240263-cell, l200240088-creator)",
        ha="center",
        va="top",
        fontsize=8.2,
        color="#334155",
    )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    plt.tight_layout()
    plt.savefig(OUTPUT_PATH, dpi=220, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Generated architecture diagram: {OUTPUT_PATH}")


if __name__ == "__main__":
    generate_diagram()
