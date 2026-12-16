# StackUp Engineering Academy — Data Engineering Assessment
## Comprehensive Submission Notes & Architectural Remediation Dossier
**Candidate / Trainee:** Akhilesh  
**Submission Repository:** `solutions/submissions/akhilesh/`  
**Execution Environment:** Windows 11 / Python 3.11 / DuckDB / PySpark / Apache Kafka / Apache Airflow / Docker  

---

## 1. Executive Summary & Verification Matrix

All tasks across the four pillars (from **1.1 through 4.3**) have been reviewed, verified, and implemented (see [`RUN_INSTRUCTIONS.md`](../RUN_INSTRUCTIONS.md) for full execution steps):

| Pillar | Task | Description | Source File Location | Status |
| :--- | :--- | :--- | :--- | :---: |
| **Pillar 1** | **1.1** | Vectorized cleaning & derived columns on `projects.csv` | [`submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](submissions/akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| | **1.2** | Star schema DDL with pure SQL SCD Type 2 `dim_employee` (from cleaned Pillar 1 data), unknown sentinel `0`, & closed-open interval joins | [`submissions/akhilesh/01_foundations/1.2_data_model.sql`](submissions/akhilesh/01_foundations/1.2_data_model.sql) | **Verified** |
| | **1.3** | DQ detection & remediation on `employees.csv` with 6 retained `dq_*` audit flags & collision-free emails | [`submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](submissions/akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| **Pillar 2** | **2.1** | Six analytical business queries with window functions & SCD2 self-join (Q6) querying Star Schema | [`submissions/akhilesh/02_sql_and_viz/2.2_queries.sql`](submissions/akhilesh/02_sql_and_viz/2.2_queries.sql) | **Verified** |
| | **2.2** | Full 50K transactions ETL reusing Pillar 1 modules & Task 4.3 DQ checks in ~0.7–0.8s (< 30s SLA) | [`submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py`](submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py) | **Verified** |
| | **2.3** | Query optimization with EXPLAIN bottleneck breakdown, CTE isolation & composite indexing | [`submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql`](submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql) | **Verified** |
| | **2.4** | Executive Power BI Project Spend Performance Dashboard (`.pbix`) | [`submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix`](submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix) | **Verified** |
| **Pillar 3** | **3.1** | PySpark distributed pipeline (100K events → 5 Parquet tables), UTC timezone, `SPARK_HOME` isolation & 1:1 escalation matching | [`submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py`](submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py) | **Verified** |
| | **3.2** | Kafka streaming (8,333 events, 50ms simulation) & Critical escalation topic routing | [`submissions/akhilesh/03_big_data/3.2_kafka_streaming.py`](submissions/akhilesh/03_big_data/3.2_kafka_streaming.py) | **Verified** |
| | **3.3** | Airflow DAG reusing shared DQ gate (`>= 80%` key-column completeness), shared ETL transforms, `write_outputs()`, & XCom report | [`submissions/akhilesh/03_big_data/3.3_airflow_dag.py`](submissions/akhilesh/03_big_data/3.3_airflow_dag.py) | **Verified** |
| **Pillar 4** | **4.1** | Multi-stage Docker containerization with pinned minimal dependencies (< 250MB) | [`submissions/akhilesh/04_infrastructure/4.1_Dockerfile`](submissions/akhilesh/04_infrastructure/4.1_Dockerfile) | **Verified** |
| | **4.2** | Enterprise Data Governance Document cataloging all 45 canonical columns (UAE PDPL & GDPR) | [`submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md`](submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md) | **Verified** |
| | **4.3** | Configurable Data Quality Framework across 6+ dimensions (incl. composite PKs, distribution, freshness, z-score outliers) | [`submissions/akhilesh/04_infrastructure/4.2_dq_framework.py`](submissions/akhilesh/04_infrastructure/4.2_dq_framework.py) | **Verified** |

> **File Naming Note:** Under `02_sql_and_viz/` (`2.1_etl_full.py` → Task 2.2, `2.2_queries.sql` → Task 2.1) and `04_infrastructure/` (`4.2_dq_framework.py` → Task 4.3, `4.3_data_governance_document.md` → Task 4.2), the table above maps each file explicitly to its corresponding task.

---

## 2. Key Architectural Remediations & Technical Innovations

### 2.1 SCD Type 2 Star Schema & Closed-Open Interval Join (Task 1.2)
* **Cleaned Pillar 1 Source:** Warehouse dimensions (`dim_project`, `dim_employee`) ingest the cleaned Pillar 1 outputs (`projects_clean.csv`, `employees_clean.csv`) so remediated emails, hire dates, salaries, and experience values flow cleanly into analytics.
* **Pure SQL Generation Without Duplicate Current Rows:** `dim_employee` SCD Type 2 history is populated via ANSI SQL CTEs combining `employees_salary_history.csv` with `employees_clean.csv` only when no history exists or the current state differs from the latest history snapshot.
* **Unknown Approver Sentinel (`employee_key = 0`):** Unapproved transactions map to a dedicated `UNASSIGNED` member (`employee_key = 0`) rather than attributing unapproved spend to `EMP0001`.
* **Elimination of Duplicate Fact Transactions:** In `fact_transactions`, the join to `dim_employee` uses a closed-open interval (`>= e.valid_from AND < e.valid_to`), eliminating duplicate fact records on boundary dates.

### 2.2 Vectorized Cleaning & Collision-Free Email Generation (Tasks 1.1 & 1.3)
* **Explicit DQ Audit Flags:** Boolean audit columns (`dq_missing_email`, `dq_invalid_hire_date`, `dq_negative_experience`, `dq_self_manager`, `dq_salary_outlier`, `dq_status_conflict`) are explicitly retained on `employees_clean.csv` alongside the 12 canonical schema columns.
* **Zero Email Collisions:** Missing corporate emails (`first.last@presight.ai`) are derived via vectorized string normalization and checked against existing addresses with deterministic numeric suffixes (`first.last1@presight.ai`).
* **Defensible Imputations & Multi-Level Bounds:** Invalid/implausible hire dates are masked before computing level-grouped medians; negative experience uses `abs(years_experience)`; salary outliers are checked across all 5 levels; inactive managers supervising active staff and invalid statuses are flagged in `dq_status_conflict`.

### 2.3 Big Data Reliability: PySpark & Kafka (Tasks 3.1 & 3.2)
* **Explicit UTC Session Timezone & `SPARK_HOME` Isolation:** Configured `spark.sql.session.timeZone = UTC` and cleared external `SPARK_HOME` env overrides while pinning `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` to `sys.executable`.
* **True Action Timing & Temporal Guard:** Task 3.1e measures execution time across each aggregation plus its `.parquet()` write action, and `build_escalation_log()` enforces `resolved_at >= raised_at` alongside 1-to-1 sequential `row_number()` matching.
* **Standard 50ms Streaming Delay:** Producer defaults to a 50ms delay across all 8,333 events in `events_2025_01.jsonl` and records `"execution_mode"` (`live_kafka` vs `offline_fallback`) in `summary.json`.

### 2.4 Production Airflow Orchestration (Task 3.3)
* **Declarative DQ Gate (`run_data_quality_checks`):** Reloads all three datasets, runs the shared Task 4.3 `run_data_quality_checks()` framework, enforces `>= 80%` completeness on every key column plus primary-key/amount invariants, and raises `ValueError` (with `on_failure_callback` alerting) to block downstream tasks on failure.
* **Shared ETL Modules & Output Persistence:** `transform_and_enrich` and `load_to_output` reuse shared Pillar 1/2 functions (resolved case-insensitively via `_resolve_ci_path`) and persist cleaned CSVs via `write_outputs()`, while `generate_pipeline_report` pulls raw/clean counts, DQ summary, and written paths via XCom.

### 2.5 Complete 45-Column Data Governance Framework (Task 4.2)
* **Zero Phantom Fields, Complete Coverage:** Catalogs all **45 canonical columns** across `projects.csv` (11), `employees.csv` (12), `transactions.json` (12), and `employees_salary_history.csv` (10).
* **Regulatory Compliance:** Rigorous alignment with UAE Federal Decree Law No. 45/2021 (UAE PDPL), EU GDPR, and statutory 10-year retention policies under UAE Labor Law.

### 2.6 Minimal Pinned Docker Container & Compose Override (Task 4.1 Bonus)
* Pinned lightweight dependencies (`pandas==2.2.2`, `numpy==1.26.4`, `duckdb==0.10.2`), reducing the multi-stage container footprint from > 2 GB down to < 250 MB, with an `Akhilesh -> akhilesh` compatibility symlink for Linux containers.
* **Docker Compose Override (`docker-compose.override.yml`):** Allows running the ETL container via `docker-compose run --rm --build etl` and mounts `./solutions` and `3.3_airflow_dag.py` into Airflow.

---

## 3. How to Run Each Solution File

```bash
# Pillar 1 — Foundations (Tasks 1.1, 1.2, 1.3)
python "solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql"

# Pillar 2 — SQL & Data Visualization (Tasks 2.1, 2.2, 2.3)
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql"

# Pillar 3 — Big Data Processing (Tasks 3.1, 3.2, 3.3)
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"

# Pillar 4 — Infrastructure & DQ (Tasks 4.1, 4.3)
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
docker build -t presight-etl:latest .
docker run --rm -v "${PWD}/outputs:/app/outputs" presight-etl:latest
```
