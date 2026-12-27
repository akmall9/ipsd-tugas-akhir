# Deployment Guide: Supabase PostgreSQL + Streamlit Community Cloud

**Author:** Alfin (`l200240088-creator` / `L200240088`) — Role 3: Dashboard & Cloud Deployment Engineer

## 1. Provision Supabase PostgreSQL (IPv4 Session Pooler)
1. Create a free project at [supabase.com](https://supabase.com).
2. Open **SQL Editor** and run `sql/schema.sql` (optional: the ETL pipeline also applies `sql/schema.sql` automatically via `CREATE TABLE IF NOT EXISTS`).
3. Go to **Project Settings → Database → Connection string → Session pooler (IPv4 compatible, port 5432)**.
4. Copy the URI:
   ```text
   postgresql://postgres.<project-ref>:<password>@aws-0-<region>.pooler.supabase.com:5432/postgres?sslmode=require
   ```
   > **Important:** Use **Session Pooler (IPv4)** rather than Direct Connection (IPv6) because Google Colab and Streamlit Community Cloud run on IPv4-only egress networks.

## 2. Run the ETL Notebook in Google Colab
1. Open `notebooks/FinalProject_IPSD_ETL.ipynb` in Google Colab.
2. In Colab left sidebar → **Secrets (🔑)**, add a secret named `DATABASE_URL` with your Supabase Session Pooler URI and enable Notebook access.
3. Run all cells (`Runtime → Run all`) to ingest the UTC window (`2026-12-01T00:00:00Z` to `2026-12-12T23:59:59Z`), execute PySpark quality gates & aggregations, and UPSERT into Supabase.
4. Re-run the load stage once to verify **idempotency** (`duplicate_event_ids = 0`) and record a second audit trail row in `pipeline_run_audit`.

## 3. Deploy to Streamlit Community Cloud
1. Push this repository to GitHub (public or accessible repo).
2. Sign in to [share.streamlit.io](https://share.streamlit.io) with GitHub.
3. Click **New app**:
   - **Repository:** `<owner>/<repo>`
   - **Branch:** `main`
   - **Main file path:** `app.py`
4. Open **Advanced settings → Secrets** and add:
   ```toml
   DATABASE_URL = "postgresql://postgres.<project-ref>:<password>@aws-0-<region>.pooler.supabase.com:5432/postgres?sslmode=require"
   ```
5. Click **Deploy!** and verify all sidebar filters (UTC date range, country/region, magnitude & depth sliders/categories, tsunami/alert/type) and all 5 analytical tabs.
