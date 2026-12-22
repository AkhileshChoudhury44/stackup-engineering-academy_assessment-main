# StackUp Engineering Academy — Data Engineering Assessment
## Trainee Submission Dossier

**Candidate:** Akhilesh  
**Learning Pathway:** Fullstack Data Engineering  
**Submission Directory:** `solutions/submissions/akhilesh/`  
**Target Database:** PostgreSQL 15 / PySpark / Apache Kafka / Apache Airflow / Docker  
**Master Execution Guide:** [RUN_INSTRUCTIONS.md](../../../RUN_INSTRUCTIONS.md)  
**Decisions & assumptions:** [SUBMISSION_NOTES.md](../../SUBMISSION_NOTES.md)  

---

## 📁 Repository Structure & Deliverables

All solutions have been structured strictly into their designated pillar directories:

```text
solutions/submissions/akhilesh/
│
├── README.md                        # Master submission index
│
├── 01_Foundations/                  # Pillar 1 — Foundations
│   ├── 1.1&1.3_etl_pipeline.py      # Tasks 1.1 & 1.3: Projects & Employees Vectorized ETL
│   ├── 1.2_data_model.sql           # Task 1.2: Star Schema DDL & SCD Type 2 History
│   ├── notebooks/exploration.ipynb  # Exploratory Data Analysis (EDA)
│   └── README.md                    # Pillar 1 Architecture & Execution Guide
│
├── 02_sql_and_viz/                  # Pillar 2 — SQL & Data Visualization
│   ├── 2.1_etl_full.py              # Task 2.2: Full-Scale Transaction ETL (50K in ~1s)
│   ├── 2.2_queries.sql              # Task 2.1: Six Business Queries with Window Functions
│   ├── 2.3_Explain.sql              # Task 2.3: Query Optimisation & EXPLAIN ANALYZE
│   ├── 2.4_Dashboard.pbix           # Task 2.4: Power BI Executive Dashboard
│   ├── 2.4_Dashboard.md / 2.4_dashboard_design.md  # Dashboard specification & real KPI values
│   └── README.md                    # Pillar 2 Architecture & Execution Guide
│
├── 03_big_data/                     # Pillar 3 — Big Data Processing
│   ├── 3.1_spark_events_pipeline.py # Task 3.1: PySpark Event Processing (100K JSONL → 5 Parquet tables)
│   ├── 3.2_kafka_streaming.py       # Task 3.2: Kafka Real-Time Ingestion & Critical Routing
│   ├── 3.3_airflow_dag.py           # Task 3.3: Production Airflow DAG (Dubai Timezone)
│   └── README.md                    # Pillar 3 Architecture & Execution Guide
│
└── 04_infrastructure/               # Pillar 4 — Infrastructure & Governance
    ├── 4.1_Dockerfile               # Task 4.1: Production Multi-Stage Container (non-root, ~441 MB)
    ├── 4.2_dq_framework.py          # Task 4.3: Config-driven Data Quality Framework (7 check types + 3 bonus checks)
    ├── 4.3_data_governance_document.md # Task 4.2: 45-Column Compliance Catalog (UAE PDPL & GDPR); copy at outputs/data_governance_document.md
    ├── requirements.txt             # Pinned Container Runtime Dependencies (pandas, numpy)
    └── README.md                    # Pillar 4 Architecture & Execution Guide
```

---

## 🎯 Verification & Deliverables Matrix

| Pillar | Task | Description | Output Artifact Location | Status |
| :--- | :--- | :--- | :--- | :---: |
| **Pillar 1** | **1.1** | Projects cleaning with 6 derived columns (budget_variance, is_over_budget, duration_days, budget_utilisation_pct, status_category, risk_level) | `outputs/results/Akhilesh/01_foundations/projects_clean.csv` (500 rows × 17 columns) | **Complete** |
| | **1.2** | Star schema & SCD Type 2 employee history | PostgreSQL database `presight_warehouse` (star schema tables) | **Complete** |
| | **1.3** | Employees DQ audit & collision-free email remediation | `outputs/results/Akhilesh/01_foundations/employees_clean.csv` | **Complete** |
| **Pillar 2** | **2.1** | Six analytical business queries with window functions | Queries in `2.2_queries.sql` (run against the warehouse built by 1.2) | **Complete** |
| | **2.2** | 50K transaction ETL pipeline (< 30s SLA) | All 3 Clean CSVs & `pipeline_summary.txt` in `outputs/` | **Complete** |
| | **2.3** | EXPLAIN ANALYZE bottleneck analysis; rewrite removes 2,679 duplicate rows and real PostgreSQL plans: 14.9 ms to 1.03 ms (~14x) using partial covering indexes plus a materialized average | Plan & Composite Indexes in `2.3_Explain.sql` | **Complete** |
| | **2.4** | Power BI Executive Spend Dashboard | `solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix` | **Complete** |
| **Pillar 3** | **3.1** | PySpark pipeline (100,000 events → 99,996 after dedup → 5 Parquet tables, ~105 s) | `outputs/results/Akhilesh/03_big_data/spark/` | **Complete** |
| | **3.2** | Real-time Kafka streaming (50ms delay, critical routing); verified against a live broker: 1,000 messages, 2 Critical forwarded | `outputs/results/Akhilesh/03_big_data/kafka/summary.json` | **Complete** |
| | **3.3** | Production Airflow DAG with business DQ gate | `3.3_airflow_dag.py` | **Complete** |
| **Pillar 4** | **4.1** | Multi-stage Dockerfile (441 MB, runs ETL in 1–5 s) & Compose Override | `4.1_Dockerfile` & `docker-compose.override.yml` (repo root) | **Complete** |
| | **4.2** | Enterprise Data Governance Document (45 columns) | `outputs/data_governance_document.md` | **Complete** |
| | **4.3** | Configurable Data Quality Framework | `outputs/results/Akhilesh/04_infrastructure/` | **Complete** |

---

## 🚀 Quick Execution Guide

For detailed OS-specific execution instructions across Windows PowerShell, Command Prompt, and macOS/Linux, refer directly to:
👉 **[RUN_INSTRUCTIONS.md](../../../RUN_INSTRUCTIONS.md)**

### Fast Verification Commands (Windows PowerShell)

```powershell
# 1. Activate Virtual Environment
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
venv\Scripts\activate

# 2. Run Pillar 1 (Foundations ETL & Data Model)
python "solutions/submissions/akhilesh/01_Foundations/1.1&1.3_etl_pipeline.py"
python "solutions/submissions/akhilesh/01_Foundations/1.2_load_warehouse.py"

# 3. Run Pillar 2 (Transactions ETL, Queries, & Query Optimization)
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.2_queries.sql
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.3_Explain.sql

# 4. Run Pillar 3 (Big Data Spark, Kafka, & Airflow Pipelines)
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both --max 1000
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"
# or trigger in live Airflow: docker exec presight-airflow-webserver airflow dags trigger presight_etl_pipeline

# 5. Run Pillar 4 (Data Quality Framework & Container Run)
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
docker-compose run etl
```
