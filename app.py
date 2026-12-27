"""Interactive Seismic Analytics Dashboard (Streamlit Community Cloud).

Authored by: Alfin Ditya Mu’izz (l200240088-creator / L200240088)
Role 3: Dashboard & Cloud Deployment Engineer
Team: Ahsanu Amal, Muhammad Naufal Santoso, Alfin Ditya Mu’izz

Connects securely to Supabase PostgreSQL via IPv4 Session Pooler (Streamlit Secrets)
or local DATABASE_URL fallback, with TTL caching and rich multi-dimensional filters.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from dotenv import load_dotenv
from plotly.subplots import make_subplots

load_dotenv()

st.set_page_config(
    page_title="Time-Windowed Seismic Cloud Data Platform",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="expanded",
)

MAG_ORDER = ["Minor", "Light", "Moderate", "Strong"]
DEPTH_ORDER = ["Shallow", "Intermediate", "Deep"]
DAY_ORDER = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

MAG_COLORS = {
    "Minor": "#38bdf8",
    "Light": "#22c55e",
    "Moderate": "#f59e0b",
    "Strong": "#ef4444",
}

DEPTH_COLORS = {
    "Shallow": "#ef4444",
    "Intermediate": "#f59e0b",
    "Deep": "#3b82f6",
}


def _resolve_database_url() -> str | None:
    """Resolve PostgreSQL URI from Streamlit Secrets first, then environment."""
    try:
        if "DATABASE_URL" in st.secrets:
            return str(st.secrets["DATABASE_URL"])
        if "supabase" in st.secrets and "database_url" in st.secrets["supabase"]:
            return str(st.secrets["supabase"]["database_url"])
    except Exception:
        pass
    return os.getenv("DATABASE_URL")


def _open_connection():
    db_url = _resolve_database_url()
    if not db_url:
        raise RuntimeError(
            "DATABASE_URL is not configured. Add DATABASE_URL to .streamlit/secrets.toml "
            "(Streamlit Cloud Secrets) or environment variables."
        )
    kwargs = {"connect_timeout": 15}
    if "supabase.com" in db_url and "sslmode=" not in db_url:
        kwargs["sslmode"] = "require"
    return psycopg2.connect(db_url, **kwargs)


@st.cache_data(ttl=300, show_spinner="Loading seismic warehouse data...")
def load_warehouse_data() -> dict[str, pd.DataFrame]:
    """Fetch fact, pre-aggregated summary, quarantine, and audit tables with 5-min TTL."""
    queries = {
        "facts": """
            SELECT
                event_id, event_time_utc, event_date_utc, event_hour_utc,
                day_of_week, day_of_week_num, magnitude, mag_type, magnitude_category,
                depth_km, depth_category, latitude, longitude, place,
                country_region, region_type, event_type, status, tsunami_flag,
                significance, alert_level, felt_reports, cdi, mmi, net, url, last_run_id
            FROM fact_earthquakes
            ORDER BY event_time_utc DESC
        """,
        "audit": """
            SELECT
                run_id, window_start_utc, window_end_utc, raw_count, clean_count,
                rejected_count, loaded_count, chunks_fetched, boundary_dedup_dropped,
                execution_duration_sec, status, notes, executed_at_utc
            FROM pipeline_run_audit
            ORDER BY executed_at_utc DESC
            LIMIT 50
        """,
        "quarantine": """
            SELECT
                run_id, event_id, magnitude, depth_km, latitude, longitude,
                place, event_type, rejection_reasons, ingested_at_utc
            FROM quarantine_earthquakes
            ORDER BY quarantine_id DESC
            LIMIT 2000
        """,
        "agg_mag": "SELECT * FROM agg_magnitude_summary ORDER BY sort_order",
        "agg_depth": "SELECT * FROM agg_depth_summary ORDER BY sort_order",
        "agg_geo": "SELECT * FROM agg_geography_summary ORDER BY event_count DESC LIMIT 50",
    }

    data: dict[str, pd.DataFrame] = {}
    conn = _open_connection()
    try:
        with conn.cursor() as cur:
            for name, sql in queries.items():
                cur.execute(sql)
                cols = [desc[0] for desc in cur.description]
                rows = cur.fetchall()
                data[name] = pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()

    if not data["facts"].empty:
        data["facts"]["event_time_utc"] = pd.to_datetime(data["facts"]["event_time_utc"], utc=True)
        data["facts"]["event_date_utc"] = pd.to_datetime(data["facts"]["event_date_utc"]).dt.date
        data["facts"]["tsunami_label"] = data["facts"]["tsunami_flag"].map(
            {1: "Tsunami Alert", 0: "No Tsunami"}
        )

    return data


def _apply_theme(dark_mode: bool) -> None:
    """Inject cohesive Dark/Light CSS for Streamlit shell, sidebar, and KPI cards."""
    if dark_mode:
        bg = "#0f172a"
        sidebar_bg = "#1e293b"
        card_bg = "#1e293b"
        border = "#334155"
        text = "#f8fafc"
        muted = "#94a3b8"
        accent = "#38bdf8"
    else:
        bg = "#ffffff"
        sidebar_bg = "#f1f5f9"
        card_bg = "#f8fafc"
        border = "#cbd5e1"
        text = "#0f172a"
        muted = "#475569"
        accent = "#2563eb"

    st.markdown(
        f"""
        <style>
        .stApp, [data-testid="stAppViewContainer"], [data-testid="stHeader"] {{
            background-color: {bg};
            color: {text};
        }}
        [data-testid="stSidebar"] {{
            background-color: {sidebar_bg};
            border-right: 1px solid {border};
        }}
        [data-testid="stSidebar"] * {{
            color: {text};
        }}
        [data-testid="stMetric"] {{
            background-color: {card_bg};
            border: 1px solid {border};
            border-radius: 10px;
            padding: 12px 16px;
        }}
        [data-testid="stMetricLabel"] p, .stCaption, [data-testid="stCaptionContainer"] {{
            color: {muted} !important;
        }}
        h1, h2, h3, h4, p, label {{
            color: {text};
        }}
        a {{
            color: {accent} !important;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def _style_plotly(fig: go.Figure, dark_mode: bool) -> go.Figure:
    """Apply consistent dark/light theme styling to every Plotly chart."""
    if dark_mode:
        fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(15,23,42,0.5)",
            font=dict(color="#f8fafc"),
        )
        fig.update_xaxes(gridcolor="#334155", zerolinecolor="#475569")
        fig.update_yaxes(gridcolor="#334155", zerolinecolor="#475569")
    else:
        fig.update_layout(
            template="plotly_white",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(255,255,255,1)",
            font=dict(color="#0f172a"),
        )
        fig.update_xaxes(gridcolor="#e2e8f0", zerolinecolor="#cbd5e1")
        fig.update_yaxes(gridcolor="#e2e8f0", zerolinecolor="#cbd5e1")
    return fig


def render_dashboard() -> None:
    with st.sidebar:
        st.header("🎛️ Analytical Filters")
        dark_mode = st.toggle("🌙 Dark Mode", value=True)
        if st.button("🔄 Refresh Warehouse Cache", width="stretch"):
            st.cache_data.clear()
            st.rerun()

    _apply_theme(dark_mode)

    st.title("🌍 Time-Windowed Seismic Cloud Data Platform")
    st.caption(
        "IPDS Final Project • UTC Windowed USGS API → PySpark Quality Gates → "
        "Supabase PostgreSQL (IPv4 Session Pooler) → Streamlit Community Cloud"
    )

    try:
        data = load_warehouse_data()
    except Exception as exc:
        st.error(f"Database connection failed: {exc}")
        st.info(
            "Configure `DATABASE_URL` in Streamlit Secrets (`.streamlit/secrets.toml`) "
            "using your Supabase IPv4 Session Pooler URI (port 5432)."
        )
        return

    facts = data["facts"]
    audit = data["audit"]
    quarantine = data["quarantine"]

    if facts.empty:
        st.warning("No records found in `fact_earthquakes`. Run the PySpark ETL pipeline first.")
        return

    total_db_events = len(facts)
    min_date: date = facts["event_date_utc"].min()
    max_date: date = facts["event_date_utc"].max()
    min_mag = float(facts["magnitude"].min())
    max_mag = float(facts["magnitude"].max())
    min_depth = float(facts["depth_km"].min())
    max_depth = float(facts["depth_km"].max())

    all_regions = sorted(facts["country_region"].dropna().unique().tolist())
    all_region_types = sorted(facts["region_type"].dropna().unique().tolist())
    all_alerts = sorted(facts["alert_level"].dropna().unique().tolist())
    all_event_types = sorted(facts["event_type"].dropna().unique().tolist())
    available_mag_cats = [c for c in MAG_ORDER if c in facts["magnitude_category"].unique()]
    available_depth_cats = [c for c in DEPTH_ORDER if c in facts["depth_category"].unique()]

    # ======================== SIDEBAR FILTERS ========================
    with st.sidebar:
        st.subheader("1. UTC Time Window")
        date_range = st.date_input(
            "UTC Date Range",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
        )
        if isinstance(date_range, tuple) and len(date_range) == 2:
            start_date, end_date = date_range
        else:
            start_date = end_date = date_range if isinstance(date_range, date) else min_date

        hour_range = st.slider(
            "UTC Hour of Day (00–23)",
            min_value=0,
            max_value=23,
            value=(0, 23),
        )

        st.subheader("2. Geography")
        selected_region_types = st.multiselect(
            "Region Type",
            options=all_region_types,
            default=all_region_types,
        )
        selected_regions = st.multiselect(
            "Country / Region (searchable, empty = all)",
            options=all_regions,
            default=[],
            placeholder="Search e.g. Indonesia, Alaska, Japan...",
        )

        st.subheader("3. Magnitude")
        mag_slider = st.slider(
            "Magnitude Range",
            min_value=round(min_mag, 2),
            max_value=round(max_mag, 2),
            value=(round(min_mag, 2), round(max_mag, 2)),
            step=0.1,
        )
        selected_mag_cats = st.multiselect(
            "Magnitude Category",
            options=available_mag_cats,
            default=available_mag_cats,
        )

        st.subheader("4. Depth (km)")
        depth_slider = st.slider(
            "Depth Range (km)",
            min_value=round(min_depth, 1),
            max_value=round(max_depth, 1),
            value=(round(min_depth, 1), round(max_depth, 1)),
            step=1.0,
        )
        selected_depth_cats = st.multiselect(
            "Depth Category",
            options=available_depth_cats,
            default=available_depth_cats,
        )

        st.subheader("5. Domain Risk Controls")
        tsunami_choice = st.radio(
            "Tsunami Flag",
            options=["All Events", "Tsunami Alert Only", "No Tsunami Only"],
            index=0,
        )
        selected_alerts = st.multiselect(
            "PAGER Alert Level",
            options=all_alerts,
            default=all_alerts,
        )
        selected_types = st.multiselect(
            "Event Type",
            options=all_event_types,
            default=all_event_types,
        )

        st.divider()
        st.markdown(
            """
            **👥 Team Credits (IPDS)**
            - **Ahsanu Amal** (`L200240101`)  
              *Role 1: Ingestion & Time-Window*
            - **Muhammad Naufal Santoso** (`L200240263`)  
              *Role 2: Spark & Warehouse*
            - **Alfin Ditya Mu’izz** (`L200240088`)  
              *Role 3: Dashboard & Cloud*
            """
        )

    # ======================== APPLY FILTERS ========================
    mask = (
        (facts["event_date_utc"] >= start_date)
        & (facts["event_date_utc"] <= end_date)
        & (facts["event_hour_utc"] >= hour_range[0])
        & (facts["event_hour_utc"] <= hour_range[1])
        & (facts["region_type"].isin(selected_region_types))
        & (facts["magnitude"] >= mag_slider[0])
        & (facts["magnitude"] <= mag_slider[1])
        & (facts["magnitude_category"].isin(selected_mag_cats))
        & (facts["depth_km"] >= depth_slider[0])
        & (facts["depth_km"] <= depth_slider[1])
        & (facts["depth_category"].isin(selected_depth_cats))
        & (facts["alert_level"].isin(selected_alerts))
        & (facts["event_type"].isin(selected_types))
    )
    if selected_regions:
        mask &= facts["country_region"].isin(selected_regions)
    if tsunami_choice == "Tsunami Alert Only":
        mask &= facts["tsunami_flag"] == 1
    elif tsunami_choice == "No Tsunami Only":
        mask &= facts["tsunami_flag"] == 0

    filtered = facts.loc[mask].copy()
    filtered_count = len(filtered)
    pct_of_db = (filtered_count / total_db_events * 100.0) if total_db_events else 0.0

    # ======================== KPI SUMMARY CARDS ========================
    latest_pass_rate = None
    if not audit.empty and audit.iloc[0]["raw_count"] > 0:
        latest_pass_rate = audit.iloc[0]["clean_count"] / audit.iloc[0]["raw_count"] * 100.0

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric(
        "Filtered / Total DB Events",
        f"{filtered_count:,}",
        f"{pct_of_db:.1f}% of {total_db_events:,} in DB",
    )
    k2.metric(
        "Max / Avg Magnitude",
        f"M {filtered['magnitude'].max():.2f}" if filtered_count else "N/A",
        f"Avg M {filtered['magnitude'].mean():.2f}" if filtered_count else "—",
    )
    shallow_pct = (
        (filtered["depth_category"] == "Shallow").mean() * 100.0 if filtered_count else 0.0
    )
    k3.metric(
        "Avg Depth (km)",
        f"{filtered['depth_km'].mean():.1f} km" if filtered_count else "N/A",
        f"{shallow_pct:.1f}% Shallow (<70 km)" if filtered_count else "—",
    )
    tsunami_cnt = int(filtered["tsunami_flag"].sum()) if filtered_count else 0
    alert_cnt = int((filtered["alert_level"] != "none").sum()) if filtered_count else 0
    k4.metric(
        "Tsunami / PAGER Alerts",
        f"{tsunami_cnt} Tsunami",
        f"{alert_cnt} PAGER alerts",
    )
    k5.metric(
        "Latest DQ Pass Rate",
        f"{latest_pass_rate:.2f}%" if latest_pass_rate is not None else "N/A",
        f"{int(audit.iloc[0]['rejected_count']):,} quarantined" if not audit.empty else "—",
    )

    if filtered.empty:
        st.warning("No earthquake events match the active filter combination. Broaden your sidebar filters.")
        return

    # ======================== MULTI-VIEW TABS ========================
    tab_time, tab_risk, tab_geo, tab_explorer, tab_audit = st.tabs(
        [
            "📈 Time-Series (UTC)",
            "📊 Magnitude, Depth & Risk",
            "🗺️ Geography & Epicenter Map",
            "🔎 Data Explorer",
            "🛡️ Pipeline Audit & Quarantine",
        ]
    )

    # ---------------- TAB 1: TIME-SERIES ----------------
    with tab_time:
        daily = (
            filtered.groupby("event_date_utc", as_index=False)
            .agg(
                event_count=("event_id", "count"),
                avg_magnitude=("magnitude", "mean"),
                max_magnitude=("magnitude", "max"),
            )
            .sort_values("event_date_utc")
        )

        fig_daily = make_subplots(specs=[[{"secondary_y": True}]])
        fig_daily.add_trace(
            go.Bar(
                x=daily["event_date_utc"],
                y=daily["event_count"],
                name="Event Count",
                marker_color="#2563eb",
                opacity=0.85,
            ),
            secondary_y=False,
        )
        fig_daily.add_trace(
            go.Scatter(
                x=daily["event_date_utc"],
                y=daily["max_magnitude"],
                name="Max Magnitude",
                mode="lines+markers",
                line=dict(color="#ef4444", width=2.5),
            ),
            secondary_y=True,
        )
        fig_daily.update_layout(
            title="Daily Seismic Activity & Peak Magnitude (UTC)",
            hovermode="x unified",
            height=400,
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        )
        fig_daily.update_yaxes(title_text="Event Count", secondary_y=False)
        fig_daily.update_yaxes(title_text="Max Magnitude", secondary_y=True)
        st.plotly_chart(_style_plotly(fig_daily, dark_mode), width="stretch")

        c1, c2 = st.columns(2)
        with c1:
            hourly = (
                filtered.groupby("event_hour_utc", as_index=False)
                .agg(event_count=("event_id", "count"), avg_magnitude=("magnitude", "mean"))
                .sort_values("event_hour_utc")
            )
            fig_hour = px.bar(
                hourly,
                x="event_hour_utc",
                y="event_count",
                color="avg_magnitude",
                color_continuous_scale="Blues",
                title="Hourly Distribution (UTC 00–23)",
                labels={"event_hour_utc": "UTC Hour", "event_count": "Events", "avg_magnitude": "Avg Mag"},
            )
            fig_hour.update_xaxes(dtick=2)
            st.plotly_chart(_style_plotly(fig_hour, dark_mode), width="stretch")

        with c2:
            dow = (
                filtered.groupby("day_of_week", as_index=False)
                .agg(event_count=("event_id", "count"), avg_magnitude=("magnitude", "mean"))
            )
            dow["day_of_week"] = pd.Categorical(dow["day_of_week"], categories=DAY_ORDER, ordered=True)
            dow = dow.sort_values("day_of_week")
            fig_dow = px.bar(
                dow,
                x="day_of_week",
                y="event_count",
                color="avg_magnitude",
                color_continuous_scale="Teal",
                title="Events by Day of Week (UTC)",
                labels={"day_of_week": "Day of Week", "event_count": "Events", "avg_magnitude": "Avg Mag"},
            )
            st.plotly_chart(_style_plotly(fig_dow, dark_mode), width="stretch")

    # ---------------- TAB 2: MAGNITUDE, DEPTH & RISK ----------------
    with tab_risk:
        r1, r2 = st.columns(2)
        with r1:
            mag_dist = (
                filtered.groupby("magnitude_category", as_index=False)
                .agg(event_count=("event_id", "count"), avg_sig=("significance", "mean"))
            )
            mag_dist["magnitude_category"] = pd.Categorical(
                mag_dist["magnitude_category"], categories=MAG_ORDER, ordered=True
            )
            mag_dist = mag_dist.sort_values("magnitude_category")
            fig_mag = px.bar(
                mag_dist,
                x="magnitude_category",
                y="event_count",
                color="magnitude_category",
                color_discrete_map=MAG_COLORS,
                text="event_count",
                title="Distribution by Magnitude Category",
                labels={"magnitude_category": "Magnitude Tier", "event_count": "Events"},
            )
            fig_mag.update_layout(showlegend=False)
            st.plotly_chart(_style_plotly(fig_mag, dark_mode), width="stretch")

        with r2:
            depth_dist = (
                filtered.groupby("depth_category", as_index=False)
                .agg(
                    event_count=("event_id", "count"),
                    avg_mag=("magnitude", "mean"),
                    avg_sig=("significance", "mean"),
                    tsunami_count=("tsunami_flag", "sum"),
                )
            )
            depth_dist["depth_category"] = pd.Categorical(
                depth_dist["depth_category"], categories=DEPTH_ORDER, ordered=True
            )
            depth_dist = depth_dist.sort_values("depth_category")
            fig_depth = px.bar(
                depth_dist,
                x="depth_category",
                y="event_count",
                color="depth_category",
                color_discrete_map=DEPTH_COLORS,
                text="event_count",
                title="Distribution by Depth Zone (Shallow <70, Interm. 70–300, Deep >300 km)",
                labels={"depth_category": "Depth Zone", "event_count": "Events"},
            )
            fig_depth.update_layout(showlegend=False)
            st.plotly_chart(_style_plotly(fig_depth, dark_mode), width="stretch")

        # Cross-dimensional analysis: Depth vs Magnitude vs Significance & Tsunami
        scatter_df = filtered.copy()
        scatter_df["sig_size"] = scatter_df["significance"].fillna(10).clip(lower=10)
        fig_scatter = px.scatter(
            scatter_df,
            x="depth_km",
            y="magnitude",
            color="depth_category",
            color_discrete_map=DEPTH_COLORS,
            symbol="tsunami_label",
            size="sig_size",
            size_max=22,
            hover_data=["place", "country_region", "event_time_utc", "significance", "alert_level"],
            title="Cross-Dimensional Severity: Depth (km) vs. Magnitude (sized by Significance)",
            labels={"depth_km": "Depth (km)", "magnitude": "Magnitude", "depth_category": "Depth Zone"},
            height=440,
        )
        st.plotly_chart(_style_plotly(fig_scatter, dark_mode), width="stretch")

        st.subheader("Depth Zone vs. Severity & Tsunami Summary")
        st.dataframe(
            depth_dist.rename(
                columns={
                    "depth_category": "Depth Zone",
                    "event_count": "Events",
                    "avg_mag": "Avg Magnitude",
                    "avg_sig": "Avg Significance",
                    "tsunami_count": "Tsunami Flags",
                }
            ),
            width="stretch",
            hide_index=True,
        )

    # ---------------- TAB 3: GEOGRAPHY & EPICENTER MAP ----------------
    with tab_geo:
        map_df = filtered.copy()
        map_df["plot_size"] = (map_df["magnitude"].clip(lower=0.5) ** 2).clip(lower=1.0)
        fig_map = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color="magnitude_category",
            color_discrete_map=MAG_COLORS,
            category_orders={"magnitude_category": MAG_ORDER},
            size="plot_size",
            size_max=18,
            hover_name="place",
            hover_data={
                "country_region": True,
                "magnitude": ":.2f",
                "depth_km": ":.1f",
                "depth_category": True,
                "tsunami_label": True,
                "alert_level": True,
                "event_time_utc": True,
                "plot_size": False,
                "latitude": ":.3f",
                "longitude": ":.3f",
            },
            projection="natural earth",
            title=f"Interactive Global Epicenter Map ({filtered_count:,} Filtered Events)",
            height=500,
        )
        if dark_mode:
            fig_map.update_geos(
                showland=True,
                landcolor="#1e293b",
                showocean=True,
                oceancolor="#0b1220",
                lakecolor="#0b1220",
                bgcolor="rgba(0,0,0,0)",
                showcountries=True,
                countrycolor="#475569",
                showcoastlines=True,
                coastlinecolor="#64748b",
            )
        else:
            fig_map.update_geos(
                showland=True,
                landcolor="#f8fafc",
                showocean=True,
                oceancolor="#e0f2fe",
                bgcolor="rgba(0,0,0,0)",
                showcountries=True,
                countrycolor="#cbd5e1",
                showcoastlines=True,
                coastlinecolor="#94a3b8",
            )
        st.plotly_chart(_style_plotly(fig_map, dark_mode), width="stretch")

        geo_rank = (
            filtered.groupby(["country_region", "region_type"], as_index=False)
            .agg(
                event_count=("event_id", "count"),
                avg_magnitude=("magnitude", "mean"),
                max_magnitude=("magnitude", "max"),
                avg_depth_km=("depth_km", "mean"),
                tsunami_count=("tsunami_flag", "sum"),
                avg_significance=("significance", "mean"),
            )
            .sort_values("event_count", ascending=False)
        )

        g1, g2 = st.columns([3, 2])
        with g1:
            top15 = geo_rank.head(15).iloc[::-1]
            fig_geo = px.bar(
                top15,
                x="event_count",
                y="country_region",
                color="max_magnitude",
                orientation="h",
                color_continuous_scale="YlOrRd",
                title="Top 15 Most Affected Countries / Regions",
                labels={
                    "event_count": "Event Count",
                    "country_region": "Country / Region",
                    "max_magnitude": "Max Mag",
                },
                height=460,
            )
            st.plotly_chart(_style_plotly(fig_geo, dark_mode), width="stretch")

        with g2:
            st.subheader("Regional Seismic Breakdown")
            st.dataframe(
                geo_rank.head(25).round(2),
                width="stretch",
                hide_index=True,
                height=420,
            )

    # ---------------- TAB 4: SEARCHABLE DATA EXPLORER ----------------
    with tab_explorer:
        ex1, ex2, ex3 = st.columns([3, 2, 1])
        with ex1:
            search_query = st.text_input(
                "Search Place, Country/Region, or Event ID",
                placeholder="e.g. Indonesia, Alaska, Ring of Fire, us7000...",
            )
        with ex2:
            sort_col = st.selectbox(
                "Sort By",
                options=["event_time_utc", "magnitude", "depth_km", "significance"],
                index=0,
            )
        with ex3:
            sort_desc = st.checkbox("Descending", value=True)

        explorer_df = filtered.copy()
        if search_query.strip():
            q = search_query.strip().lower()
            explorer_df = explorer_df[
                explorer_df["place"].fillna("").str.lower().str.contains(q, regex=False)
                | explorer_df["country_region"].fillna("").str.lower().str.contains(q, regex=False)
                | explorer_df["event_id"].fillna("").str.lower().str.contains(q, regex=False)
            ]

        explorer_df = explorer_df.sort_values(sort_col, ascending=not sort_desc)

        st.caption(f"Showing {len(explorer_df):,} matching events")
        display_cols = [
            "event_id",
            "event_time_utc",
            "magnitude",
            "magnitude_category",
            "depth_km",
            "depth_category",
            "country_region",
            "place",
            "tsunami_flag",
            "alert_level",
            "significance",
            "event_type",
            "url",
        ]
        st.dataframe(
            explorer_df[display_cols].head(1000),
            width="stretch",
            hide_index=True,
            column_config={"url": st.column_config.LinkColumn("USGS Page", display_text="Open")},
        )

        csv_bytes = explorer_df[display_cols].to_csv(index=False).encode("utf-8")
        st.download_button(
            "⬇️ Download Filtered Slice (CSV)",
            data=csv_bytes,
            file_name=f"seismic_filtered_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}Z.csv",
            mime="text/csv",
        )

    # ---------------- TAB 5: PIPELINE AUDIT & QUARANTINE ----------------
    with tab_audit:
        st.subheader("Persistent Pipeline Run Audit (`pipeline_run_audit`)")
        if audit.empty:
            st.info("No pipeline run audit entries recorded yet.")
        else:
            st.dataframe(audit, width="stretch", hide_index=True)

        st.subheader("Data Quality Quarantine Breakdown (`quarantine_earthquakes`)")
        if quarantine.empty:
            st.success("Zero quarantined records recorded.")
        else:
            reason_series = (
                quarantine["rejection_reasons"]
                .dropna()
                .str.split("|")
                .explode()
                .value_counts()
                .reset_index()
            )
            reason_series.columns = ["rejection_rule", "count"]
            q1, q2 = st.columns([2, 3])
            with q1:
                fig_q = px.bar(
                    reason_series,
                    x="rejection_rule",
                    y="count",
                    text="count",
                    color="rejection_rule",
                    title="Records Rejected per Quality Gate Rule",
                )
                fig_q.update_layout(showlegend=False)
                st.plotly_chart(_style_plotly(fig_q, dark_mode), width="stretch")
            with q2:
                st.caption("Sample Quarantined Records (latest runs)")
                st.dataframe(quarantine.head(100), width="stretch", hide_index=True, height=360)

        st.subheader("Pre-Aggregated Warehouse Summary Tables")
        s1, s2 = st.columns(2)
        with s1:
            st.caption("`agg_magnitude_summary`")
            st.dataframe(data["agg_mag"], width="stretch", hide_index=True)
        with s2:
            st.caption("`agg_depth_summary`")
            st.dataframe(data["agg_depth"], width="stretch", hide_index=True)

    # ======================== TEAM CREDITS FOOTER ========================
    st.divider()
    st.subheader("👥 Project Credits — Infrastructure and Platforms Data Science (IPDS)")
    c_m1, c_m2, c_m3 = st.columns(3)
    with c_m1:
        st.markdown(
            "**Ahsanu Amal** (`L200240101`)  \n"
            "Role 1: Ingestion & Time-Window Engineer  \n"
            "[GitHub: @akmall9](https://github.com/akmall9)"
        )
    with c_m2:
        st.markdown(
            "**Muhammad Naufal Santoso** (`L200240263`)  \n"
            "Role 2: Spark & Warehouse Engineer  \n"
            "[GitHub: @l200240263-cell](https://github.com/l200240263-cell)"
        )
    with c_m3:
        st.markdown(
            "**Alfin Ditya Mu’izz** (`L200240088`)  \n"
            "Role 3: Dashboard & Cloud Deployment Engineer  \n"
            "[GitHub: @l200240088-creator](https://github.com/l200240088-creator)"
        )
    st.caption(
        "Role 4 (Architecture, QA & Reporting Lead): Joint Team • "
        "Course: Infrastructure and Platforms Data Science (IPDS) — Lecturer: Reinal Ariyuda • "
        "Source: USGS Earthquake API"
    )


if __name__ == "__main__":
    render_dashboard()
