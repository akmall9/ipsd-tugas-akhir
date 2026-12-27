# Time-Windowed Cloud Data Platform — IPDS Final Project

End-to-end cloud data engineering platform built for **Infrastructure and Platforms Data Science (IPDS)** (Lecturer: Reinal Ariyuda):

```text
USGS Earthquake REST API (Explicit UTC Window)
   └──► Role 1: Adaptive UTC Chunked Ingestion & Type Normalization (Python)
          └──► Role 2: PySpark Quality Gates, Quarantine, Feature Engineering & Aggregations
                 └──► Supabase PostgreSQL (IPv4 Session Pooler, Idempotent UPSERT + Audit)
                        └──► Role 3: Multi-Filter Streamlit Community Cloud Dashboard
```

## Team & Role Attribution

| Member | NIM | GitHub Account | Primary Role | Key Modules & Artifacts |
| :--- | :--- | :--- | :--- | :--- |
| **Ahsanu Amal** | `L200240101` | `akmall9` | **Role 1:** Ingestion & Time-Window Engineer | `src/config.py`, `src/ingestion/usgs_client.py`, `tests/test_ingestion_boundaries.py`, Colab Sections 1–2 |
| **Muhammad Naufal Santoso** | `L200240263` | `l200240263-cell` | **Role 2:** Spark & Warehouse Engineer | `sql/schema.sql`, `src/spark/transformer.py`, `src/warehouse/postgres_loader.py`, `src/pipeline.py`, `tests/test_spark_quality_and_idempotency.py`, Colab Sections 3–5 |
| **Alfin Ditya Mu’izz** | `L200240088` | `l200240088-creator` | **Role 3:** Dashboard & Cloud Deployment Engineer | `app.py`, `requirements.txt`, `.streamlit/config.toml`, `.streamlit/secrets.toml.example`, `docs/DEPLOYMENT_GUIDE.md` |
| **All Members** | All | All | **Role 4:** Architecture, QA & Reporting Lead | `notebooks/FinalProject_IPSD_ETL.ipynb`, `docs/architecture_diagram.png`, QA tests, `report/Report_FinalProject_IPSD_GroupX.pdf` |

## Deployment Links

- **GitHub Repository:** https://github.com/akmall9/ipsd-tugas-akhir
- **Open ETL Notebook in Google Colab:** https://colab.research.google.com/github/akmall9/ipsd-tugas-akhir/blob/main/notebooks/FinalProject_IPSD_ETL.ipynb
- **Live Streamlit Community Cloud Dashboard:** *(pending Streamlit Cloud deployment URL)*

## Repository Structure

```text
.
├── app.py                                 # Role 3: Multi-filter Streamlit Cloud dashboard
├── requirements.txt                       # Runtime deps for Streamlit Community Cloud
├── requirements-dev.txt                   # Full dev/ETL/QA deps (PySpark, Jupyter, ReportLab)
├── .streamlit/
│   ├── config.toml                        # Dashboard theme & server config
│   └── secrets.toml.example               # Template for Supabase IPv4 Session Pooler URI
├── sql/
│   └── schema.sql                         # Role 2: Full PostgreSQL/Supabase DDL (8 tables)
├── src/
│   ├── config.py                          # Role 1: UTC window & retry config
│   ├── ingestion/usgs_client.py           # Role 1: UTC chunking, bisection, flattening
│   ├── spark/transformer.py               # Role 2: PySpark schema, quality gates, enrichment
│   ├── warehouse/postgres_loader.py       # Role 2: Idempotent UPSERT & run-audit loader
│   └── pipeline.py                        # End-to-end ETL CLI runner
├── notebooks/
│   └── FinalProject_IPSD_ETL.ipynb        # Executed Google Colab-ready PySpark ETL notebook
├── tests/
│   ├── test_ingestion_boundaries.py       # Role 1: UTC boundary & normalization tests
│   └── test_spark_quality_and_idempotency.py # Role 2: Quality gate & idempotency tests
├── docs/
│   ├── DEPLOYMENT_GUIDE.md                # Supabase Session Pooler & Streamlit Cloud guide
│   └── architecture_diagram.png           # End-to-end system architecture diagram
└── scripts/
    ├── build_colab_notebook.py
    ├── generate_architecture_diagram.py
    ├── generate_report_pdf.py
    └── package_submission.sh
```

## Running the ETL in Google Colab (Recommended Cloud Workflow)

`notebooks/FinalProject_IPSD_ETL.ipynb` is **100% self-contained** (auto-installs `pyspark` & `psycopg2-binary` and embeds the full Role 1 + Role 2 pipeline & SQL DDL):

1. Open `notebooks/FinalProject_IPSD_ETL.ipynb` in [Google Colab](https://colab.research.google.com/) (via **Upload** or **GitHub → Open in Colab** once pushed).
2. Open the **Secrets (🔑)** sidebar in Colab, add `DATABASE_URL` with your **Supabase IPv4 Session Pooler URI** (port `5432`), and toggle **Notebook access ON**.
3. Click **Runtime → Run all** to execute the 12-day UTC ingestion, PySpark quality gates, Supabase UPSERT, and automated idempotency re-run verification.

## Quick Start (Local or Supabase)

1. Configure `DATABASE_URL` in `.env` (or `.streamlit/secrets.toml` / Colab Secrets):
   ```bash
   cp .env.example .env
   ```
2. Run the UTC-windowed PySpark ETL pipeline (`2026-12-01T00:00:00Z` to `2026-12-12T23:59:59Z`):
   ```bash
   python -m src.pipeline --start 2026-12-01T00:00:00Z --end 2026-12-12T23:59:59Z
   ```
3. Launch the Streamlit dashboard:
   ```bash
   streamlit run app.py
   ```
4. Run automated QA test suite:
   ```bash
   pytest -v
   ```
