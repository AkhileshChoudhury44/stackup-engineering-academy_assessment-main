# How to Execute This Assessment Project

This guide provides step-by-step execution instructions, architectural design notes, and the verification matrix across **Windows (PowerShell & Command Prompt)** and **macOS / Linux (bash & zsh)** for the solutions in `solutions/submissions/akhilesh/`.

**Candidate / Trainee:** Akhilesh  
**Submission Folder:** `solutions/submissions/akhilesh/`  
**Execution Environment:** Windows 11 / Python 3.11 / DuckDB / PySpark / Apache Kafka / Apache Airflow / Docker

---

## 1. Executive Summary & Verification Matrix

All tasks across the four pillars (**1.1 through 4.3**) have been implemented and verified:

| Pillar | Task | Description | Source File Location | Status |
| :--- | :--- | :--- | :--- | :---: |
| **Pillar 1** | **1.1** | Vectorised cleaning & derived columns on `projects.csv` | [`solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](solutions/submissions/akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| | **1.2** | Star schema DDL with pure SQL SCD Type 2 `dim_employee` (from cleaned Pillar 1 outputs), sentinel `0`, & closed-open interval joins | [`solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql`](solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql) | **Verified** |
| | **1.3** | DQ detection & remediation on `employees.csv` with 6 retained `dq_*` audit flags & collision-free emails | [`solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py`](solutions/submissions/akhilesh/01_foundations/1.1%261.3_etl_pipeline.py) | **Verified** |
| **Pillar 2** | **2.1** | Six analytical business queries with window functions & SCD2 self-join (Q6) | [`solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql`](solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql) | **Verified** |
| | **2.2** | Full 50K transactions ETL reusing Pillar 1 & 4 modules in ~0.7–0.8s (< 30s SLA) | [`solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py`](solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py) | **Verified** |
| | **2.3** | Query optimisation with EXPLAIN bottleneck breakdown, CTE isolation & composite indexing | [`solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql`](solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql) | **Verified** |
| | **2.4** | Executive Power BI Project Spend Performance Dashboard (`.pbix`) | [`solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix`](solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix) | **Verified** |
| **Pillar 3** | **3.1** | PySpark distributed pipeline (100K events → 5 Parquet tables), UTC timezone, `SPARK_HOME` isolation & 1:1 escalation matching | [`solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py`](solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py) | **Verified** |
| | **3.2** | Kafka streaming (8,333 events, 50ms delay) & Critical escalation topic routing | [`solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py`](solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py) | **Verified** |
| | **3.3** | Airflow DAG reusing shared DQ gate (`>= 80%` key-column completeness), shared ETL transforms, `write_outputs()`, & XCom report | [`solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py`](solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py) | **Verified** |
| **Pillar 4** | **4.1** | Multi-stage Docker containerisation + `docker-compose.override.yml` | [`Dockerfile`](Dockerfile) / [`solutions/submissions/akhilesh/04_infrastructure/4.1_Dockerfile`](solutions/submissions/akhilesh/04_infrastructure/4.1_Dockerfile) | **Verified** |
| | **4.2** | Enterprise Data Governance Document cataloging all 45 canonical columns (UAE PDPL & EU GDPR) | [`solutions/submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md`](solutions/submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md) | **Verified** |
| | **4.3** | Configurable Data Quality Framework (6+ checks + composite PKs, distribution, freshness, z-score outliers) | [`solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py`](solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py) | **Verified** |

> **File Naming Note:** Under `02_sql_and_viz/` (`2.1_etl_full.py` → Task 2.2, `2.2_queries.sql` → Task 2.1) and `04_infrastructure/` (`4.2_dq_framework.py` → Task 4.3, `4.3_data_governance_document.md` → Task 4.2), the table above maps every file directly to its assessment task number.

---

## 2. Key Architectural Remediations & Technical Highlights

### 2.1 SCD Type 2 Star Schema & Closed-Open Interval Join (Task 1.2)
* **Cleaned Pillar 1 Source:** `dim_project` and `dim_employee` ingest the cleaned Pillar 1 outputs (`projects_clean.csv`, `employees_clean.csv`) rather than raw operational files.
* **Pure SQL Generation Without Duplicate Current Rows:** `dim_employee` SCD Type 2 history is populated via ANSI SQL CTEs combining `employees_salary_history.csv` with `employees_clean.csv` only when no history exists or the current state differs from the latest history snapshot.
* **Unknown Approver Sentinel (`employee_key = 0`):** Unapproved transactions map to a dedicated `UNASSIGNED` member (`employee_key = 0`) instead of attributing unapproved spend to `EMP0001`.
* **Elimination of Duplicate Fact Transactions:** `fact_transactions` joins `dim_employee` via a closed-open interval (`>= e.valid_from AND < e.valid_to`), eliminating duplicate fact rows on boundary dates.

### 2.2 Vectorised Cleaning & Collision-Free Email Generation (Tasks 1.1 & 1.3)
* **Explicit DQ Audit Flags:** All 6 boolean audit columns (`dq_missing_email`, `dq_invalid_hire_date`, `dq_negative_experience`, `dq_self_manager`, `dq_salary_outlier`, `dq_status_conflict`) are retained on `employees_clean.csv` alongside the 12 canonical schema columns.
* **Zero Email Collisions:** Missing corporate emails are derived vectorised from `full_name` (`first.last@presight.ai`) with deterministic suffixing (`first.last1@presight.ai`) to prevent collisions.
* **Defensible Imputations & Multi-Level Bounds:** Invalid/implausible hire dates are masked before computing level-grouped medians; negative experience uses `abs(years_experience)`; salary outliers are checked across all 5 organizational levels; inactive managers supervising active employees and invalid statuses are flagged in `dq_status_conflict`.

### 2.3 Big Data Reliability: PySpark & Kafka (Tasks 3.1 & 3.2)
* **Explicit UTC & `SPARK_HOME` Isolation:** Enforces `spark.sql.session.timeZone = UTC` and clears any stale external `SPARK_HOME` while pinning `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` to `sys.executable`.
* **True Action Timing & Temporal Guard:** Task 3.1e times each aggregation plus its `.parquet()` write action after caching cleaned events, and `build_escalation_log()` enforces `resolved_at >= raised_at` alongside sequential 1-to-1 `row_number()` pairing.
* **Standard 50ms Streaming Delay:** Kafka producer defaults to `0.05s` (50ms) across all 8,333 events in `events_2025_01.jsonl`, tracks `"execution_mode"` (`live_kafka` vs `offline_fallback`), and routes `Critical` escalations to `presight.escalations.critical`.

### 2.4 Production Airflow Orchestration (Task 3.3)
* **Declarative DQ Gate (`run_data_quality_checks`):** Reloads all three datasets, runs the shared Task 4.3 `run_data_quality_checks()` engine, enforces `>= 80%` completeness on every key column plus primary-key/amount invariants, and raises `ValueError` (with `on_failure_callback` logging) to block downstream tasks on failure.
* **Shared ETL Modules & Output Persistence:** `transform_and_enrich` and `load_to_output` reuse shared Pillar 1/2 functions (resolved case-insensitively via `_resolve_ci_path`) and persist CSVs via `write_outputs()`, while `generate_pipeline_report` pulls raw/clean counts, DQ summary, and file paths via XCom.

### 2.5 Infrastructure, Governance & DQ Framework (Tasks 4.1–4.3)
* **Multi-Stage Docker & Compose Override:** `Dockerfile` and `4.1_Dockerfile` use a `python:3.11-slim` multi-stage build with pinned dependencies (`pandas==2.2.2`, `numpy==1.26.4`, `duckdb==0.10.2`), compatibility symlink (`Akhilesh -> akhilesh`), and `docker-compose.override.yml` (`docker-compose run --rm --build etl`).
* **Complete 45-Column Governance Document:** Catalogs all 45 canonical columns across all 4 datasets with UAE PDPL (Federal Decree Law No. 45/2021), EU GDPR, UAE Labor Law 10-year retention rules, least-privilege RBAC, and Mermaid/ASCII lineage diagrams.
* **Extensible DQ Framework:** Supports `DQ_CONFIG` rules for completeness, single & composite PKs, numeric ranges (`allow_null`), non-future dates, date ordering, non-negativity, foreign keys, permitted values, plus 3-sigma outliers, distribution skew, and freshness checks.

### 2.6 Executive Power BI Dashboard (Task 2.4)
* **File:** [`solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix`](solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix)
* Includes KPI cards (Total Budget, Actual Spend, % Over-Budget Projects, Total Transactions), Q1 departmental spend vs. budget bar chart, Q5 monthly spend trend line chart, Top 10 projects by budget variance table, Q3 vendor concentration donut chart, and Region/Status/Year slicers.

---

## 3. Environment Setup

### 3.1 Open the Project Folder
```bash
cd stackup-engineering-academy_assessment-main
```

### 3.2 Create and Activate a Python Virtual Environment

#### Windows (PowerShell)
```powershell
python -m venv venv
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
venv\Scripts\activate
```

#### Windows (Command Prompt / CMD)
```cmd
python -m venv venv
venv\Scripts\activate.bat
```

#### macOS / Linux (bash / zsh)
```bash
python3 -m venv venv
source venv/bin/activate
```

### 3.3 Install Python Dependencies
```bash
pip install --upgrade pip
pip install -r requirements.txt
```

### 3.4 Start Docker Background Services
```bash
docker compose up -d
# or: docker-compose up -d
```

* **Kafka UI:** [http://localhost:8080](http://localhost:8080)
* **Airflow Webserver UI:** [http://localhost:8081](http://localhost:8081) (`admin` / `admin`)
* **PostgreSQL:** `localhost:5432` (`presight` / `presight123`)

---

## 4. Pillar 1 — Foundations

### 4.1 Run Python ETL (Projects & Employees Cleaning)
> **Note:** Enclose file paths containing `&` in quotes.

```bash
python "solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py"
```
**Artifacts Generated:**
* `outputs/results/Akhilesh/01_foundations/projects_clean.csv`
* `outputs/results/Akhilesh/01_foundations/employees_clean.csv`
* `outputs/results/Akhilesh/01_foundations/data_quality_report.txt`

### 4.2 Build Star Schema & SCD Type 2 DDL (`1.2_data_model.sql`)
```bash
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql"
```
*(Python fallback if DuckDB CLI is not on PATH: `python -c "import duckdb; con=duckdb.connect('presight_warehouse.duckdb'); con.execute(open('solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql', encoding='utf-8').read()); print('Data model created successfully!')"`)*

---

## 5. Pillar 2 — SQL & Data Visualization

### 5.1 Run Full 50K Transactions ETL
```bash
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
```
**Artifacts Generated (in `outputs/results/Akhilesh/02_sql_and_viz/` and mirrored to `outputs/`):**
* `projects_clean.csv`, `employees_clean.csv`, `transactions_clean.csv`, and `pipeline_summary.txt`

### 5.2 Execute Six Analytical Business Queries
```bash
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql"
```

### 5.3 Execute Query Optimisation & EXPLAIN Benchmarks
```bash
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql"
```

### 5.4 Open Power BI Dashboard (Task 2.4)
Open `solutions/submissions/akhilesh/02_sql_and_viz/2.4_Dashboard.pbix` in Power BI Desktop.

---

## 6. Pillar 3 — Big Data Processing

### 6.1 Run PySpark Batch Events Pipeline (100K Events)
```bash
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
```
**Artifacts Generated:** 5 Parquet tables in `outputs/results/Akhilesh/03_big_data/spark/`.

### 6.2 Run Kafka Streaming Producer & Consumer (8,333 Events)
```bash
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both
```
**Artifacts Generated:** `outputs/results/Akhilesh/03_big_data/kafka/summary.json`

### 6.3 Run Airflow DAG Pipeline (`3.3_airflow_dag.py`)

#### Option A: Docker Airflow Cluster
1. Start services (`docker compose up -d`). Note `docker-compose.override.yml` mounts both `3.3_airflow_dag.py` and `./solutions:/opt/airflow/solutions`.
2. Open [http://localhost:8081](http://localhost:8081) (`admin` / `admin`) and unpause/trigger `presight_etl_pipeline` (`0 6 * * *` `Asia/Dubai`, tags: `['presight', 'etl', 'assessment']`), or trigger via CLI:
   ```bash
   docker exec presight-airflow-webserver airflow dags trigger presight_etl_pipeline
   ```

#### Option B: Standalone Local Simulation Runner
```bash
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"
```
**Artifacts Generated:** `outputs/results/Akhilesh/03_big_data/etl_outputs/*` and `outputs/results/Akhilesh/03_big_data/pipeline_report_<DATE>.txt`.

---

## 7. Pillar 4 — Infrastructure & Governance

### 7.1 Run Data Quality Framework
```bash
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
```
**Artifacts Generated (in `outputs/results/Akhilesh/04_infrastructure/` and mirrored to `outputs/`):**
* `dq_report_projects.md` / `.json`
* `dq_report_employees.md` / `.json`
* `dq_report_transactions.md` / `.json`
* `dq_report_employees_salary_history.md` / `.json`

### 7.2 Containerised ETL Execution (Task 4.1)

#### Option 1: Docker Compose (Recommended / Task 4.1 Bonus)
```bash
docker-compose run --rm --build etl
```

#### Option 2: Standard Docker CLI
* **Windows (PowerShell):**
  ```powershell
  docker build -t presight-etl:latest .
  docker run --rm -v "${PWD}/outputs:/app/outputs" presight-etl:latest
  ```
* **Windows (CMD):**
  ```cmd
  docker build -t presight-etl:latest .
  docker run --rm -v "%cd%/outputs:/app/outputs" presight-etl:latest
  ```
* **macOS / Linux:**
  ```bash
  docker build -t presight-etl:latest .
  docker run --rm -v "$(pwd)/outputs:/app/outputs" presight-etl:latest
  ```

### 7.3 Review Data Governance Document
* Source file: [`solutions/submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md`](solutions/submissions/akhilesh/04_infrastructure/4.3_data_governance_document.md)

---

## 8. Troubleshooting & Quick Execution Summary

| Issue | Root Cause | Solution |
| :--- | :--- | :--- |
| **PowerShell script execution blocked** | Default restricted execution policy | Run `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process` before `venv\Scripts\activate`. |
| **Command syntax error on `1.1&1.3_etl_pipeline.py`** | `&` is a reserved shell operator | Always quote the path: `python "solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py"`. |
| **PySpark `JavaPackage` / `SPARK_HOME` error** | External `SPARK_HOME` overriding bundled JARs | `3.1_spark_events_pipeline.py` clears `SPARK_HOME` automatically and pins `PYSPARK_PYTHON` to `sys.executable`. |
| **Docker Linux path casing** | Windows NTFS `akhilesh` vs `Akhilesh` | Dockerfiles target `akhilesh` with an `Akhilesh -> akhilesh` symlink; Python loaders resolve segments case-insensitively. |

```powershell
# Full Windows PowerShell End-to-End Run
python "solutions/submissions/akhilesh/01_foundations/1.1&1.3_etl_pipeline.py"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/01_foundations/1.2_data_model.sql"
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql"
duckdb presight_warehouse.duckdb -f "solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql"
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
docker-compose run --rm --build etl
```
