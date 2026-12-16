# StackUp Engineering Academy — Data Engineering Assessment
## Comprehensive Submission Notes & Architectural Remediation Dossier
**Candidate / Trainee:** Akhilesh  
**Submission Repository:** `solutions/submissions/Akhilesh/`  
**Execution Environment:** Windows 11 / Python 3.11 / DuckDB / PySpark / Apache Kafka / Apache Airflow / Docker  

---

## 1. Executive Summary & Verification Matrix

All tasks across the four pillars (from **1.1 through 4.3**) have been reviewed, verified, and systematically implemented according to the assessment specifications and panel remediation guidance:

| Pillar | Task | Description | Source File Location | Status |
| :--- | :--- | :--- | :--- | :---: |
| **Pillar 1** | **1.1** | Vectorized cleaning & 7 derived columns on `projects.csv` | [`submissions/Akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](submissions/Akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| | **1.2** | Star schema DDL with pure SQL SCD Type 2 `dim_employee` (from cleaned Pillar 1 data), unknown sentinel `0`, & closed-open interval joins | [`submissions/Akhilesh/01_foundations/1.2_data_model.sql`](submissions/Akhilesh/01_foundations/1.2_data_model.sql) | **Verified** |
| | **1.3** | DQ detection & remediation on `employees.csv` with explicit audit flags & collision-free emails | [`submissions/Akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](submissions/Akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| **Pillar 2** | **2.1** | Six analytical business queries with window functions & SCD2 self-join (Q6) querying Star Schema | [`submissions/Akhilesh/02_sql_and_viz/2.2_queries.sql`](submissions/Akhilesh/02_sql_and_viz/2.2_queries.sql) | **Verified** |
| | **2.2** | Full 50K transactions ETL reusing Pillar 1 modules & Task 4.3 DQ checks in ~0.7s (< 30s SLA) | [`submissions/Akhilesh/02_sql_and_viz/2.1_etl_full.py`](submissions/Akhilesh/02_sql_and_viz/2.1_etl_full.py) | **Verified** |
| | **2.3** | Query optimization with EXPLAIN bottleneck breakdown, CTE isolation & composite indexing | [`submissions/Akhilesh/02_sql_and_viz/2.3_Explain.sql`](submissions/Akhilesh/02_sql_and_viz/2.3_Explain.sql) | **Verified** |
| **Pillar 3** | **3.1** | PySpark distributed pipeline (100K events → 5 Parquet tables), explicit UTC timezone & 1:1 escalation matching | [`submissions/Akhilesh/03_big_data/3.1_spark_events_pipeline.py`](submissions/Akhilesh/03_big_data/3.1_spark_events_pipeline.py) | **Verified** |
| | **3.2** | Kafka streaming with 50ms throughput simulation & Critical escalation topic routing | [`submissions/Akhilesh/03_big_data/3.2_kafka_streaming.py`](submissions/Akhilesh/03_big_data/3.2_kafka_streaming.py) | **Verified** |
| | **3.3** | Airflow DAG reusing shared DQ gate (`>= 80%` key-column completeness), shared ETL transforms, `write_outputs()`, & XCom report | [`submissions/Akhilesh/03_big_data/3.3_airflow_dag.py`](submissions/Akhilesh/03_big_data/3.3_airflow_dag.py) | **Verified** |
| **Pillar 4** | **4.1** | Multi-stage Docker containerization with pinned minimal dependencies (< 250MB) | [`submissions/Akhilesh/04_infrastructure/4.1_Dockerfile`](submissions/Akhilesh/04_infrastructure/4.1_Dockerfile) | **Verified** |
| | **4.2** | Enterprise Data Governance Document cataloging all 45 canonical columns (UAE PDPL & GDPR) | [`submissions/Akhilesh/04_infrastructure/4.3_data_governance_document.md`](submissions/Akhilesh/04_infrastructure/4.3_data_governance_document.md) | **Verified** |
| | **4.3** | Configurable Data Quality Framework across 6+ dimensions (incl. composite PKs, distribution, freshness, z-score outliers) | [`submissions/Akhilesh/04_infrastructure/4.2_dq_framework.py`](submissions/Akhilesh/04_infrastructure/4.2_dq_framework.py) | **Verified** |
| **Testing** | **Tests** | Automated unit test suite covering ETL, DQ fixes, transaction enrichment & DQ engine | [`submissions/Akhilesh/tests/test_assessment.py`](submissions/Akhilesh/tests/test_assessment.py) | **Verified** |

---

## 2. Key Architectural Remediations & Technical Innovations

### 2.1 SCD Type 2 Star Schema & Closed-Open Interval Join (Task 1.2)
* **Cleaned Pillar 1 Source:** Warehouse dimensions (`dim_project`, `dim_employee`) ingest the cleaned Pillar 1 outputs (`projects_clean.csv`, `employees_clean.csv`) so remediated emails, hire dates, salaries, and experience values flow cleanly into analytics.
* **Pure SQL Generation Without Duplicate Current Rows:** `dim_employee` SCD Type 2 history is populated via ANSI SQL CTEs combining `employees_salary_history.csv` with `employees_clean.csv` only when no history exists or the current state differs from the latest history snapshot.
* **Unknown Approver Sentinel (`employee_key = 0`):** Unapproved transactions map to a dedicated `UNASSIGNED` member (`employee_key = 0`) rather than attributing unapproved spend to `EMP0001`.
* **Elimination of Duplicate Fact Transactions:** In `fact_transactions`, the join to `dim_employee` uses a closed-open interval:
  ```sql
  ON t.approved_by = e.employee_id
  AND TRY_CAST(t.transaction_date AS DATE) >= e.valid_from
  AND TRY_CAST(t.transaction_date AS DATE) < e.valid_to
  ```
  Replacing `BETWEEN` with `< e.valid_to` completely eliminates duplicated transactions on boundary dates.

### 2.2 Vectorized Cleaning & Collision-Free Email Generation (Tasks 1.1 & 1.3)
* **Explicit DQ Audit Flags:** Boolean audit columns (`dq_missing_email`, `dq_invalid_hire_date`, `dq_negative_experience`, `dq_self_manager`, `dq_salary_outlier`, `dq_status_conflict`) are explicitly retained on `employees_clean.csv` alongside the 12 canonical schema columns.
* **Zero Email Collisions:** For missing emails, derived corporate emails (`first.last@presight.ai`) are dynamically checked against all existing and newly generated addresses; any collisions receive incremental deterministic suffixes (`first.last1@presight.ai`).
* **Defensible Imputations & Status Conflict Detection:** Invalid/implausible hire dates are masked before computing level-grouped median hire dates; negative experience is corrected using `abs(experience)`; inactive managers supervising active employees and invalid status strings are flagged in `dq_status_conflict`.

### 2.3 Big Data Reliability: PySpark & Kafka (Tasks 3.1 & 3.2)
* **Explicit UTC Session Timezone:** Configured `.config("spark.sql.session.timeZone", "UTC")` in the SparkSession builder to prevent timezone-induced timestamp shifts across environments.
* **True Action Timing:** Task 3.1e measures execution time across each aggregation plus its `.parquet()` write action (after caching cleaned events) so timings reflect real Spark computation rather than lazy plan construction.
* **Sequential 1-to-1 Escalation Matching:** Applied `Window.partitionBy("project_id").orderBy(raised_at)` and `Window.partitionBy("project_id").orderBy(resolved_at)` with `row_number()`, ensuring each resolution is paired with exactly one escalation.
* **Standard 50ms Streaming Delay:** Producer defaults to a 50ms delay between messages as specified in Task 3.2b to simulate real-world streaming throughput without artificial overrides.

### 2.4 Production Airflow Orchestration (Task 3.3)
* **Declarative DQ Gate (`run_data_quality_checks`):** Reloads all three datasets, runs the shared Task 4.3 `run_data_quality_checks()` framework, enforces `>= 80%` completeness on every key column plus primary-key/amount invariants, and raises `ValueError` to block downstream tasks on failure.
* **Shared ETL Modules & Output Persistence:** `transform_and_enrich` and `load_to_output` reuse the shared Pillar 1/2 functions and persist cleaned CSVs via `write_outputs()`, while `generate_pipeline_report` pulls raw/clean counts, DQ summary, and written paths via XCom into `outputs/pipeline_report_<execution_date>.txt`.

### 2.5 Complete 45-Column Data Governance Framework (Task 4.2)
* **Zero Phantom Fields, Complete Coverage:** Catalogs all **45 canonical columns** across `projects.csv` (11), `employees.csv` (12), `transactions.json` (12), and `employees_salary_history.csv` (10).
* **Regulatory Compliance:** Rigorous alignment with UAE Federal Decree Law No. 45/2021 (UAE PDPL), EU GDPR, and statutory 10-year retention policies for payroll and financial records.

### 2.6 Minimal Pinned Docker Container & Compose Override (Task 4.1 Bonus)
* Pinned lightweight dependencies in `solutions/submissions/Akhilesh/04_infrastructure/requirements.txt` (`pandas==2.2.2`, `numpy==1.26.4`, `duckdb==0.10.2`), reducing the multi-stage container footprint from > 2 GB down to < 250 MB.
* **Docker Compose Override (`docker-compose.override.yml`):** Added compose override allowing the entire ETL service to be launched via a single command: `docker-compose run etl`. Handles volume mounting directly to `./outputs` on the host with `user: "0:0"` (root) to ensure flawless write permissions.

---

## 3. How to Run Each Solution File

Execute each script directly in your local terminal from the repository root:

```bash
# Activate your Python virtual environment
# Windows (PowerShell):
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
venv\Scripts\activate
# Windows (Command Prompt): venv\Scripts\activate.bat
# macOS / Linux:
source venv/bin/activate

# -------------------------------------------------------------
# Pillar 1 — Foundations (Tasks 1.1, 1.2, 1.3)
# -------------------------------------------------------------
python "solutions/submissions/Akhilesh/01_foundations/1.1&1.3_etl_pipeline.py"
duckdb presight_warehouse.duckdb -f "solutions/submissions/Akhilesh/01_foundations/1.2_data_model.sql"

# -------------------------------------------------------------
# Pillar 2 — SQL & Data Visualization (Tasks 2.1, 2.2, 2.3)
# -------------------------------------------------------------
python solutions/submissions/Akhilesh/02_sql_and_viz/2.1_etl_full.py
duckdb presight_warehouse.duckdb -f solutions/submissions/Akhilesh/02_sql_and_viz/2.2_queries.sql
duckdb presight_warehouse.duckdb -f solutions/submissions/Akhilesh/02_sql_and_viz/2.3_Explain.sql

# -------------------------------------------------------------
# Pillar 3 — Big Data Processing (Tasks 3.1 & 3.2)
# -------------------------------------------------------------
python solutions/submissions/Akhilesh/03_big_data/3.1_spark_events_pipeline.py
python solutions/submissions/Akhilesh/03_big_data/3.2_kafka_streaming.py --mode both

# -------------------------------------------------------------
# Pillar 4 — Infrastructure & Data Quality (Tasks 4.1 & 4.3)
# -------------------------------------------------------------
python solutions/submissions/Akhilesh/04_infrastructure/4.2_dq_framework.py
docker build -f solutions/submissions/Akhilesh/04_infrastructure/4.1_Dockerfile -t presight-etl:latest .
docker run --rm -v "${PWD}/outputs:/app/outputs" presight-etl:latest

# Or run using Docker Compose override (Task 4.1 Bonus):
docker-compose run --rm --build etl

# -------------------------------------------------------------
# Unit Tests (Pytest)
# -------------------------------------------------------------
pytest solutions/submissions/Akhilesh/tests/test_assessment.py -v
```

