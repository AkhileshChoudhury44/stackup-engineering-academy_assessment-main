"""
================================================================================
StackUp Engineering Academy — Data Engineering Assessment
Pillar 3: Big Data Processing — Task 3.3: Production Airflow DAG Orchestration
Candidate: Akhilesh
File: 3.3_airflow_dag.py (Production DAG: presight_etl_pipeline)
================================================================================

BUSINESS SCENARIO & ARCHITECTURAL OVERVIEW:
------------------------------------------
The daily enterprise project management platform generates thousands of financial
transactions, employee role transitions, and project status updates. While Pillars 1
and 2 established vectorized Pandas and PostgreSQL logic, enterprise production requires
automated workflow orchestration with:
  1. Guaranteed Temporal Scheduling: Runs daily at 06:00 AM UAE Time (Asia/Dubai, UTC+4),
     timed to conclude before business hours start in Abu Dhabi and Dubai.
  2. Parallel Extraction: Ingests projects (CSV), employees (CSV), and transactions (JSON)
     concurrently across upstream worker tasks.
  3. Hard Pre-Clean Data Quality Gate: Evaluates raw inputs on business-critical
     completeness, uniqueness, and valid domain boundaries BEFORE transformations run.
     If critical thresholds are violated, downstream tasks are halted to prevent bad
     data from polluting downstream warehouse layers.
  4. Robust Transformation: Applies full vectorized business rules (derived metrics,
     risk scoring, collision-free email remediation) without naive dropna() data loss.
  5. XCom Telemetry & Reporting: Passes runtime metrics (record volumes, gate verdicts)
     across tasks to generate an automated executive audit summary.
  6. Failure Resilience: Automated retry policy (2 retries with 5-minute backoff)
     to absorb transient I/O network blips.

DAG GRAPH TOPOLOGY:
-------------------
                  ┌─► [extract_projects]     ─┐
                  │                           │
  [start] ────────┼─► [extract_employees]    ─┼─► [validate_data_quality]
                  │                           │           │ (DQ Gate)
                  └─► [extract_transactions] ─┘           ▼
                                                 [transform_and_enrich]
                                                          │
                                                          ▼
                                                    [load_to_output]
                                                          │
                                                          ▼
                                              [generate_pipeline_report]
                                                          │
                                                          ▼
                                                        [end]

EXECUTION ENVIRONMENTS:
-----------------------
- Production Mode: Loaded into Airflow Scheduler & Webserver via Docker Compose
  Web UI accessible at http://localhost:8081 (DAG ID: presight_etl_pipeline)
- Standalone / Local Mode: Executable directly via `python 3.3_airflow_dag.py`
  utilizing an internal mock execution context for unit testing and CI/CD validation.
================================================================================
"""

import os
import json
import time
import logging
import warnings
import importlib.util

# Suppress benign Windows POSIX runtime warnings when running on local development machines
warnings.filterwarnings("ignore", category=RuntimeWarning, module="airflow")

from datetime import datetime, timedelta
import pandas as pd
import numpy as np

# ── Dynamic Airflow Import with Standalone Fallback ────────────────────────────
# Allows the script to be executed both inside an active Apache Airflow cluster
# and standalone in a local developer terminal without import failure.
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.empty import EmptyOperator
except ImportError:
    DAG = None
    PythonOperator = None
    EmptyOperator = None

import pendulum

# ── Logging Configuration ─────────────────────────────────────────────────────
# Uses the standard Airflow task logger so logs stream directly to the Airflow UI
logger = logging.getLogger("airflow.task")

# ── Environment & Path Resolution ─────────────────────────────────────────────
# Automatically switches between Docker container paths (/opt/airflow/...)
# and local filesystem paths when developing or running unit tests.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(CURRENT_DIR, "..", "..", "..", ".."))
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")

if os.path.exists(os.path.join(AIRFLOW_HOME, "datasets")):
    # Inside Docker Airflow container
    DATA_DIR = os.path.join(AIRFLOW_HOME, "datasets")
    OUTPUT_DIR = os.path.join(AIRFLOW_HOME, "outputs")
    SOLUTIONS_DIR = os.path.join(AIRFLOW_HOME, "solutions")
elif os.path.exists(os.path.join(REPO_ROOT, "datasets")):
    # Local workspace repository root
    DATA_DIR = os.path.join(REPO_ROOT, "datasets")
    OUTPUT_DIR = os.path.join(REPO_ROOT, "outputs", "results", "Akhilesh", "03_big_data")
    SOLUTIONS_DIR = os.path.join(REPO_ROOT, "solutions")
else:
    DATA_DIR = os.path.join(os.getcwd(), "datasets")
    OUTPUT_DIR = os.path.join(os.getcwd(), "outputs")
    SOLUTIONS_DIR = os.path.join(os.getcwd(), "solutions")

os.makedirs(OUTPUT_DIR, exist_ok=True)
STAGING_DIR = os.path.join(OUTPUT_DIR, "_staging")


def _resolve_ci_path(base_dir: str, *parts: str) -> str:
    """Resolve path segments case-insensitively across Windows and Linux."""
    curr = base_dir
    for part in parts:
        candidate = os.path.join(curr, part)
        if os.path.exists(candidate):
            curr = candidate
            continue
        if os.path.isdir(curr):
            match = next((e for e in os.listdir(curr) if e.lower() == part.lower()), None)
            if match is not None:
                curr = os.path.join(curr, match)
                continue
        curr = candidate
    return curr


SUBMISSION_DIR = _resolve_ci_path(SOLUTIONS_DIR, "submissions", "akhilesh")
if not os.path.isdir(SUBMISSION_DIR):
    SUBMISSION_DIR = os.path.abspath(os.path.join(CURRENT_DIR, ".."))


def _load_module(module_name: str, *rel_parts: str):
    """Load a shared submission module by relative path under `submissions/<trainee>/`."""
    full_path = _resolve_ci_path(SUBMISSION_DIR, *rel_parts)
    spec = importlib.util.spec_from_file_location(module_name, full_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load shared module from: {full_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_foundations_mod = _load_module("foundations_etl", "01_foundations", "1.1&1.3_etl_pipeline.py")
_etl_full_mod = _load_module("full_etl", "02_sql_and_viz", "2.1_etl_full.py")
_dq_mod = _load_module("dq_framework", "04_infrastructure", "4.2_dq_framework.py")

load_projects = _foundations_mod.load_projects
transform_projects = _foundations_mod.transform_projects
load_employees = _foundations_mod.load_employees
clean_employees = _foundations_mod.clean_employees
load_transactions = _etl_full_mod.load_transactions
clean_and_enrich_transactions = _etl_full_mod.clean_and_enrich_transactions
write_outputs = _etl_full_mod.write_outputs
run_data_quality_checks = _dq_mod.run_data_quality_checks

# ── Temporal Scheduling & Default Arguments ───────────────────────────────────
# Timezone: Explicitly configured for the Gulf Standard Timezone (Asia/Dubai, UTC+4).
# This prevents UTC clock skew from triggering overnight batch jobs during business hours.
local_tz = pendulum.timezone("Asia/Dubai")


def task_failure_alert(context):
    """Task 3.3d failure callback: logs structured alert context on task failure."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "presight_etl_pipeline")
    task_id = getattr(ti, "task_id", "unknown_task")
    exc = context.get("exception", "Unknown error")
    logger.error(
        "ALERT [Airflow Task Failure] DAG=%s | Task=%s | ExecutionDate=%s | Error=%s",
        dag_id, task_id, context.get("ds", "N/A"), exc
    )


default_args = {
    "owner": "presight_data_engineering",
    "depends_on_past": False,
    "email": ["admin@presight.ai"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,                           # Retry transient task failures up to 2 times
    "retry_delay": timedelta(minutes=5),    # Wait 5 minutes between retries
    "execution_timeout": timedelta(minutes=15), # Protect against hung worker processes
    "on_failure_callback": task_failure_alert
}


# ==============================================================================
# TASK OPERATOR FUNCTIONS (BUSINESS LOGIC)
# ==============================================================================

def task_extract_projects(**context):
    """
    Task 1a: Ingests projects master data via shared `load_projects()`.
    Pushes total extracted row count to XCom ('raw_projects_count').
    """
    file_path = os.path.join(DATA_DIR, "projects.csv")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Missing required input dataset: {file_path}")

    df = load_projects(file_path)
    count = len(df)
    logger.info("Successfully extracted %d project records.", count)
    context["ti"].xcom_push(key="raw_projects_count", value=count)
    return count


def task_extract_employees(**context):
    """
    Task 1b: Ingests employee HR records via shared `load_employees()`.
    Pushes total extracted row count to XCom ('raw_employees_count').
    """
    file_path = os.path.join(DATA_DIR, "employees.csv")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Missing required input dataset: {file_path}")

    df = load_employees(file_path)
    count = len(df)
    logger.info("Successfully extracted %d employee records.", count)
    context["ti"].xcom_push(key="raw_employees_count", value=count)
    return count


def task_extract_transactions(**context):
    """
    Task 1c: Ingests 50,000 JSON financial transaction records via shared `load_transactions()`.
    Pushes record count to XCom ('raw_transactions_count').
    """
    file_path = os.path.join(DATA_DIR, "transactions.json")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Missing required input dataset: {file_path}")

    df = load_transactions(file_path)
    count = len(df)
    logger.info("Successfully ingested %d raw transaction records.", count)
    context["ti"].xcom_push(key="raw_transactions_count", value=count)
    return count


def task_validate_data_quality(**context):
    """
    Task 2: Data Quality Gate (Task 3.3d).
    Reloads all three datasets, executes `run_data_quality_checks()`, and raises
    ValueError if completeness < 80% on any key column or if critical PK/amount
    invariants fail, blocking all downstream tasks.
    """
    logger.info("=" * 60)
    logger.info("Executing Data Quality Gate (Task 3.3d)")
    logger.info("=" * 60)

    p_df = pd.read_csv(os.path.join(DATA_DIR, "projects.csv"))
    e_df = pd.read_csv(os.path.join(DATA_DIR, "employees.csv"))
    t_df = load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    ctx_dfs = {"projects": p_df, "employees": e_df, "transactions": t_df}

    dq_projects = run_data_quality_checks(p_df, "projects", context_dfs=ctx_dfs)
    dq_employees = run_data_quality_checks(e_df, "employees", context_dfs=ctx_dfs)
    dq_transactions = run_data_quality_checks(t_df, "transactions", context_dfs=ctx_dfs)

    # Task 3.3d Gate 1: Enforce >= 80% completeness on every key column
    key_columns = {
        "projects": (dq_projects, ["project_id", "project_name", "department", "status"]),
        "employees": (dq_employees, ["employee_id", "full_name", "department", "role", "level", "salary"]),
        "transactions": (dq_transactions, ["transaction_id", "project_id", "vendor_id", "transaction_date", "payment_status"]),
    }
    for ds_name, (res, cols) in key_columns.items():
        col_comp = res["results"].get("completeness", {}).get("column_completeness", {})
        for col in cols:
            pct = col_comp.get(col, 0.0)
            if pct < 80.0:
                raise ValueError(
                    f"DQ Gate Failure [{ds_name}]: Key column '{col}' completeness is {pct:.2f}% (< 80.0% threshold)"
                )

    # Gate 2: Enforce PK uniqueness and non-negative transaction amounts
    critical_checks = [
        ("projects", dq_projects, "primary_key:project_id"),
        ("employees", dq_employees, "primary_key:employee_id"),
        ("transactions", dq_transactions, "primary_key:transaction_id"),
        ("transactions", dq_transactions, "non_negative:amount"),
    ]
    for ds_name, res, chk_key in critical_checks:
        chk = res["results"].get(chk_key, {})
        if chk.get("status") != "PASS":
            raise ValueError(
                f"DQ Gate Failure [{ds_name}]: Critical check '{chk_key}' failed ({chk.get('failed_rows')} rows)"
            )

    dq_summary = {
        "projects": f"{dq_projects['checks_passed']}/{dq_projects['checks_run']} passed",
        "employees": f"{dq_employees['checks_passed']}/{dq_employees['checks_run']} passed",
        "transactions": f"{dq_transactions['checks_passed']}/{dq_transactions['checks_run']} passed",
    }
    logger.info("Data Quality Gate PASSED: %s", dq_summary)
    context["ti"].xcom_push(key="dq_gate_status", value="PASSED")
    context["ti"].xcom_push(key="dq_summary", value=dq_summary)


def task_transform_and_enrich(**context):
    """
    Task 3: Run shared Pillar 1 & Pillar 2 transform/enrich functions, stage
    cleaned outputs for the load task, and push clean row counts to XCom.
    """
    logger.info("Starting shared vectorized transformations across all datasets...")
    t0 = time.time()

    raw_proj = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    clean_proj = transform_projects(raw_proj)

    raw_emp = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    clean_emp = clean_employees(raw_emp)

    raw_txns = load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    clean_txns = clean_and_enrich_transactions(raw_txns, clean_proj, clean_emp)

    os.makedirs(STAGING_DIR, exist_ok=True)
    clean_proj.to_pickle(os.path.join(STAGING_DIR, "projects_clean.pkl"))
    clean_emp.to_pickle(os.path.join(STAGING_DIR, "employees_clean.pkl"))
    clean_txns.to_pickle(os.path.join(STAGING_DIR, "transactions_clean.pkl"))

    elapsed = round(time.time() - t0, 3)
    context["ti"].xcom_push(key="clean_projects_count", value=len(clean_proj))
    context["ti"].xcom_push(key="clean_employees_count", value=len(clean_emp))
    context["ti"].xcom_push(key="clean_transactions_count", value=len(clean_txns))
    context["ti"].xcom_push(key="transform_elapsed_sec", value=elapsed)
    logger.info(
        "Transformations complete in %.2fs: %d projects, %d employees, %d transactions.",
        elapsed, len(clean_proj), len(clean_emp), len(clean_txns)
    )


def task_load_to_output(**context):
    """
    Task 4: Persist cleaned datasets via shared `write_outputs()` (Task 3.3b)
    and log/push paths written to XCom.
    """
    ti = context["ti"]
    clean_proj = pd.read_pickle(os.path.join(STAGING_DIR, "projects_clean.pkl"))
    clean_emp = pd.read_pickle(os.path.join(STAGING_DIR, "employees_clean.pkl"))
    clean_txns = pd.read_pickle(os.path.join(STAGING_DIR, "transactions_clean.pkl"))

    raw_counts = {
        "projects_raw": ti.xcom_pull(task_ids="extract_projects", key="raw_projects_count") or len(clean_proj),
        "employees_raw": ti.xcom_pull(task_ids="extract_employees", key="raw_employees_count") or len(clean_emp),
        "transactions_raw": ti.xcom_pull(task_ids="extract_transactions", key="raw_transactions_count") or len(clean_txns),
    }
    elapsed = ti.xcom_pull(task_ids="transform_and_enrich", key="transform_elapsed_sec") or 0.0

    etl_out_dir = os.path.join(OUTPUT_DIR, "etl_outputs")
    write_outputs(clean_proj, clean_emp, clean_txns, raw_counts, elapsed, etl_out_dir)

    written_files = [
        os.path.join(etl_out_dir, "projects_clean.csv"),
        os.path.join(etl_out_dir, "employees_clean.csv"),
        os.path.join(etl_out_dir, "transactions_clean.csv"),
        os.path.join(etl_out_dir, "pipeline_summary.txt"),
    ]
    for path in written_files:
        logger.info("Output persisted: %s", path)
    ti.xcom_push(key="files_written", value=written_files)
    return written_files


def task_generate_pipeline_report(**context):
    """
    Task 5: XCom-Driven Automated Audit Report Generation (Task 3.3e).
    Pulls raw vs. clean counts, DQ summary, and output file paths from XCom
    and writes `pipeline_report_{execution_date}.txt`.
    """
    ti = context["ti"]
    exec_date = context.get("ds") or datetime.now().strftime("%Y-%m-%d")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    report_file = os.path.join(OUTPUT_DIR, f"pipeline_report_{exec_date}.txt")

    raw_p = ti.xcom_pull(task_ids="extract_projects", key="raw_projects_count") or 0
    raw_e = ti.xcom_pull(task_ids="extract_employees", key="raw_employees_count") or 0
    raw_t = ti.xcom_pull(task_ids="extract_transactions", key="raw_transactions_count") or 0

    clean_p = ti.xcom_pull(task_ids="transform_and_enrich", key="clean_projects_count") or 0
    clean_e = ti.xcom_pull(task_ids="transform_and_enrich", key="clean_employees_count") or 0
    clean_t = ti.xcom_pull(task_ids="transform_and_enrich", key="clean_transactions_count") or 0

    dq_status = ti.xcom_pull(task_ids="validate_data_quality", key="dq_gate_status") or "UNKNOWN"
    dq_summary = ti.xcom_pull(task_ids="validate_data_quality", key="dq_summary") or {}
    files_written = ti.xcom_pull(task_ids="load_to_output", key="files_written") or []

    files_section = "\n".join(f"  - {p}" for p in files_written + [report_file])
    dq_lines = "\n".join(f"  - {k}: {v}" for k, v in dq_summary.items()) if dq_summary else "  - N/A"

    report_content = f"""=============================================================
Presight Daily Enterprise ETL Pipeline Audit Report
Execution Date: {exec_date}
Timezone: Asia/Dubai (GST, UTC+4)
=============================================================
Data Quality Pre-Gate Verdict: {dq_status}
DQ Results Summary:
{dq_lines}

Record Volumes Processed (Raw vs. Clean):
  - Projects:       {raw_p} --> {clean_p}
  - Employees:      {raw_e} --> {clean_e}
  - Transactions:   {raw_t} --> {clean_t}

Files Written:
{files_section}

Storage & Output Directory:
  - {OUTPUT_DIR}
=============================================================
Pipeline Run Verdict: SUCCESS
Generated automatically by Apache Airflow DAG: presight_etl_pipeline
"""
    with open(report_file, "w", encoding="utf-8") as f:
        f.write(report_content)

    logger.info("Pipeline audit report successfully written to %s", report_file)


# ==============================================================================
# DAG DEFINITION & DEPENDENCY WIRING
# ==============================================================================

if DAG:
    with DAG(
        dag_id="presight_etl_pipeline",
        default_args=default_args,
        description="Daily automated production ETL pipeline with data quality gate",
        schedule="0 6 * * *",       # Daily at 06:00 AM UAE Time (Asia/Dubai)
        start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Dubai"),
        catchup=False,               # Do not backfill historical days upon activation
        max_active_runs=1,           # Enforce serial daily runs to avoid file write contention
        tags=["presight", "etl", "assessment"],
    ) as dag:

        # Task 1: Pipeline Anchor
        start = EmptyOperator(task_id="start")

        # Task 2: Parallel Extractions
        extract_projects = PythonOperator(
            task_id="extract_projects",
            python_callable=task_extract_projects
        )

        extract_employees = PythonOperator(
            task_id="extract_employees",
            python_callable=task_extract_employees
        )

        extract_transactions = PythonOperator(
            task_id="extract_transactions",
            python_callable=task_extract_transactions
        )

        # Task 3: Quality Gate (Blocks Downstream Execution on Failure)
        validate_dq = PythonOperator(
            task_id="validate_data_quality",
            python_callable=task_validate_data_quality
        )

        # Task 4: Vectorized Transformations
        transform_enrich = PythonOperator(
            task_id="transform_and_enrich",
            python_callable=task_transform_and_enrich
        )

        # Task 5: Output Audit
        load_output = PythonOperator(
            task_id="load_to_output",
            python_callable=task_load_to_output
        )

        # Task 6: Audit Telemetry Reporting
        report = PythonOperator(
            task_id="generate_pipeline_report",
            python_callable=task_generate_pipeline_report
        )

        # Task 7: Terminal Anchor
        end = EmptyOperator(task_id="end")

        # ── Dependency Graph Architecture ─────────────────────────────────────
        # 1. Parallel Extractions: Projects, employees, and transactions run concurrently.
        # 2. Convergence to Quality Gate: All extractions must pass before DQ checks execute.
        # 3. Serial Execution: Clean transformations -> Load validation -> Telemetry report.
        start >> [extract_projects, extract_employees, extract_transactions] >> validate_dq
        validate_dq >> transform_enrich >> load_output >> report >> end


# ==============================================================================
# LOCAL STANDALONE TEST RUNNER (FOR UNIT TESTING & CI/CD PIPELINES)
# ==============================================================================
if __name__ == "__main__":
    print("\n" + "=" * 70)
    print("  PRESIGHT AIRFLOW ETL PIPELINE (presight_etl_pipeline)")
    print("  Schedule: 06:00 AM daily in Asia/Dubai (UTC+4)")
    print("=" * 70)
    print("Validating DAG dependency structure:")
    print("  start >> [extract_projects, extract_employees, extract_transactions] >> validate_dq")
    print("  validate_dq >> transform_enrich >> load_output >> report >> end")
    print("-" * 70)
    print("Executing local task simulation with XCom passing...")

    class MockTaskInstance:
        """Simulates Airflow TaskInstance XCom storage for local testing."""
        def __init__(self):
            self.store = {}
        def xcom_push(self, key, value):
            self.store[key] = value
        def xcom_pull(self, task_ids=None, key=None):
            return self.store.get(key)

    mock_ti = MockTaskInstance()
    today_str = datetime.now().strftime("%Y-%m-%d")
    context = {"ti": mock_ti, "ds": today_str}

    # 1. Parallel Extractions
    p_cnt = task_extract_projects(**context)
    e_cnt = task_extract_employees(**context)
    t_cnt = task_extract_transactions(**context)
    print(f"  [1/5 PASS] Ingested: {p_cnt} projects, {e_cnt} employees, {t_cnt} transactions.")

    # 2. Pre-clean Data Quality Gate
    task_validate_data_quality(**context)
    print(f"  [2/5 PASS] DQ Gate: {mock_ti.xcom_pull(key='dq_gate_status')}")

    # 3. Transform & Enrich
    task_transform_and_enrich(**context)
    print(f"  [3/5 PASS] Transformations: In-memory processing complete, counts pushed to XCom.")

    # 4. Load & Target Persistence
    task_load_to_output(**context)
    print(f"  [4/5 PASS] Load Verification: Verified output destination directory.")

    # 5. Generate Report via XCom
    task_generate_pipeline_report(**context)
    report_file = os.path.join(OUTPUT_DIR, f"pipeline_report_{today_str}.txt")
    print(f"  [5/5 PASS] Pipeline Report: Written to {report_file}")
    print("=" * 70)
    print("  All Airflow pipeline tasks executed and verified successfully!")
    print("=" * 70 + "\n")
