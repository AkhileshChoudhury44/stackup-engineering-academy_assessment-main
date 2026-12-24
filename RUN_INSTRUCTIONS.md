# How to Run This Assessment

Step-by-step guide for the solutions in `solutions/submissions/akhilesh/`. All commands run from the **repository root** and work on Windows (PowerShell / CMD) and macOS / Linux (use `python3` and `source venv/bin/activate` there).

**Candidate:** Akhilesh  
**Stack:** Python 3.11, PostgreSQL 15, PySpark, Apache Kafka, Apache Airflow, Docker  
**Design notes and decisions:** [`solutions/SUBMISSION_NOTES.md`](solutions/SUBMISSION_NOTES.md)

> Folder names are case-sensitive on Linux: the Pillar 1 folder is `01_Foundations` (capital F). Quote any path containing `&` (`1.1&1.3_etl_pipeline.py`).

---

## 1. Task-to-file map

The brief's task numbers do not always match the file prefixes, so use this table.

| Task | What | File |
| :--- | :--- | :--- |
| 1.1 + 1.3 | Clean projects and employees | `01_Foundations/1.1&1.3_etl_pipeline.py` |
| 1.2 | Star schema + SCD Type 2 (PostgreSQL) | `01_Foundations/1.2_load_warehouse.py`, `1.2_data_model.sql` |
| 2.1 | Six business queries | `02_sql_and_viz/2.2_queries.sql` |
| 2.2 | 50,000-transaction ETL | `02_sql_and_viz/2.1_etl_full.py` |
| 2.3 | Query optimisation (EXPLAIN ANALYZE) | `02_sql_and_viz/2.3_Explain.sql` |
| 2.4 | Power BI dashboard | `02_sql_and_viz/2.4_Dashboard.pbix` (+ `2.4_Dashboard.md`, `2.4_dashboard_design.md`) |
| 3.1 | PySpark event pipeline | `03_big_data/3.1_spark_events_pipeline.py` |
| 3.2 | Kafka streaming | `03_big_data/3.2_kafka_streaming.py` |
| 3.3 | Airflow DAG | `03_big_data/3.3_airflow_dag.py` |
| 4.1 | Docker | `04_infrastructure/4.1_Dockerfile` (same as root `Dockerfile`), `docker-compose.override.yml` |
| 4.2 | Governance document | `04_infrastructure/4.3_data_governance_document.md` (copy at `outputs/data_governance_document.md`) |
| 4.3 | Data quality framework | `04_infrastructure/4.2_dq_framework.py` |

All paths above are under `solutions/submissions/akhilesh/`.

---

## 2. One-time setup

```powershell
# Windows PowerShell
python -m venv venv
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
venv\Scripts\activate
pip install --upgrade pip
pip install -r requirements.txt
```
```bash
# macOS / Linux
python3 -m venv venv && source venv/bin/activate
pip install --upgrade pip && pip install -r requirements.txt
```
(Windows CMD: `venv\Scripts\activate.bat`.)

### Start the services you need

| Task | Services | Command |
| :--- | :--- | :--- |
| 1.2, 2.1 queries, 2.3 | PostgreSQL | `docker compose up -d postgres` |
| 3.2 live Kafka run | Zookeeper + Kafka | `docker compose up -d zookeeper kafka` |
| 3.3 inside Airflow | Postgres + Airflow stack | `docker compose up -d` |

If Docker reports that a container name such as `presight-postgres` is already in use, an older container exists. Start it with `docker start presight-postgres` instead of recreating it, or remove all old project containers (`docker rm -f $(docker ps -aq --filter name=presight-)`) and run `docker compose up -d` again.

Endpoints: PostgreSQL `localhost:5432` (`presight` / `presight123`), Kafka `localhost:9092`, Kafka UI <http://localhost:8080>, Airflow <http://localhost:8081> (`admin` / `admin`).

The PostgreSQL scripts read the standard `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` and `PGDATABASE` variables (defaults match the compose file; database name `presight_warehouse`, created automatically).

---

## 3. Run order

Pillar 1 must run before the warehouse and Pillar 2 queries because the warehouse is built from the cleaned CSVs.

### Pillar 1 — Foundations
```bash
python "solutions/submissions/akhilesh/01_Foundations/1.1&1.3_etl_pipeline.py"
python "solutions/submissions/akhilesh/01_Foundations/1.2_load_warehouse.py"
```
* Writes `outputs/results/Akhilesh/01_foundations/{projects_clean.csv, employees_clean.csv, data_quality_report.txt}`.
* `1.2_load_warehouse.py` bulk-loads staging tables with `COPY`, then builds `dim_date`, `dim_project`, `dim_employee` (SCD2), `dim_vendor`, `bridge_employee_project` and `fact_transactions`, and prints the three SCD2 validation queries (expected: no duplicate current rows, no overlapping periods).

### Pillar 2 — SQL & visualisation
```bash
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.2_queries.sql
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.3_Explain.sql
```
* `2.1_etl_full.py` runs in 1–5 seconds (limit 30 s) and writes the three cleaned CSVs plus `pipeline_summary.txt` to `outputs/` and `outputs/results/Akhilesh/02_sql_and_viz/`.
* `run_sql.py` prints each statement's row count and first rows. For the full `EXPLAIN` text use psql: `docker exec -i presight-postgres psql -U presight -d presight_warehouse < solutions/submissions/akhilesh/02_sql_and_viz/2.3_Explain.sql`.
* Q2 and Q3 return 0 rows on this data (maximum 3 active projects per manager; largest vendor share 4.36%). That is the correct answer for the strict thresholds in the brief; the SQL comments explain how to relax them.
* `2.3_Explain.sql` is rerunnable. It drops its own indexes and the `mv_pending_avg` view first, then rebuilds them.
* Dashboard: open `2.4_Dashboard.pbix` in Power BI Desktop (Windows).

### Pillar 3 — Big data
```bash
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both --max 1000
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"
```
* **3.1** needs Java and takes roughly two minutes. It writes five Parquet tables to `outputs/results/Akhilesh/03_big_data/spark/` (100,000 events in, 99,996 after de-duplication).
* **3.2** needs the Kafka broker (section 2). With the broker up the summary shows `"execution_mode": "live_kafka"`; without it the script falls back to file playback and says `offline_fallback`, so always check that field. `--max 1000` at the 50 ms delay takes about 52 seconds. Output: `outputs/results/Akhilesh/03_big_data/kafka/summary.json`.
* **3.3 standalone** runs all tasks in-process with a mock XCom and writes `outputs/results/Akhilesh/03_big_data/etl_outputs/pipeline_summary.txt` (its scratch CSV copies are git-ignored) and `pipeline_report_<DATE>.txt`.
* **3.3 in Airflow:** `docker compose up -d`, open <http://localhost:8081>, unpause `presight_etl_pipeline` (`0 6 * * *`, `Asia/Dubai`, tags `presight`, `etl`, `assessment`) and trigger it, or run `docker exec presight-airflow-webserver airflow dags trigger presight_etl_pipeline`.

### Pillar 4 — Infrastructure & governance
```bash
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
docker compose run --rm etl
```
* The DQ run writes `dq_report_<dataset>.md` / `.json` to `outputs/results/Akhilesh/04_infrastructure/` and mirrors the `.md` files to `outputs/`. Failing checks on the **raw** data (for example 3 salaries outside their level band) are real data issues and are logged as warnings.
* `docker compose run --rm etl` builds `4.1_Dockerfile` and runs the full ETL against the mounted `./outputs` folder (the ETL itself takes 1–5 s depending on volume I/O; about 10 s including container start).
* Plain Docker alternative:
  ```bash
  docker build -t presight-etl:latest .
  docker run --rm -v "$(pwd)/outputs:/app/outputs" presight-etl:latest     # PowerShell: "${PWD}/outputs:/app/outputs"; CMD: "%cd%/outputs:/app/outputs"
  ```
  The image is about 441 MB and runs as a non-root user.

---

## 4. Full end-to-end run (PowerShell)

```powershell
docker compose up -d postgres zookeeper kafka
python "solutions/submissions/akhilesh/01_Foundations/1.1&1.3_etl_pipeline.py"
python "solutions/submissions/akhilesh/01_Foundations/1.2_load_warehouse.py"
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.2_queries.sql
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.3_Explain.sql
python "solutions/submissions/akhilesh/03_big_data/3.1_spark_events_pipeline.py"
python "solutions/submissions/akhilesh/03_big_data/3.2_kafka_streaming.py" --mode both --max 1000
python "solutions/submissions/akhilesh/03_big_data/3.3_airflow_dag.py"
python "solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py"
docker compose run --rm etl
```

---

## 5. Troubleshooting

| Problem | Cause | Fix |
| :--- | :--- | :--- |
| PowerShell blocks `venv\Scripts\activate` | Restricted execution policy | `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process`, or use CMD. |
| Syntax error on `1.1&1.3_etl_pipeline.py` | `&` is a shell operator | Quote the whole path. |
| `connection refused` on port 5432 | PostgreSQL container not running | `docker compose up -d postgres` (or `docker start presight-postgres`). |
| `No module named psycopg2` | Driver missing | `pip install -r requirements.txt`. |
| Kafka summary says `offline_fallback` | Broker not running or not reachable | `docker compose up -d zookeeper kafka`, then rerun 3.2. The script logs the exact import or connection error. |
| `docker compose run etl` cannot find the Dockerfile | Run from the wrong folder | Run it from the repository root. |
| Spark `JavaPackage` / `SPARK_HOME` error | External `SPARK_HOME` overrides bundled JARs | The script clears `SPARK_HOME` and pins the Python interpreter; make sure Java is installed. |
| Path not found on Linux | Case-sensitive folders | Use `01_Foundations`; Python loaders also resolve folder case automatically. |
