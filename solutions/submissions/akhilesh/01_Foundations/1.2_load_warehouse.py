"""
StackUp Engineering Academy — Data Engineering Assessment
Pillar 1: Foundations — Task 1.2: Load the PostgreSQL star schema
Trainee: Akhilesh
File: 1.2_load_warehouse.py

What it does
  1. Creates the `presight_warehouse` database on the docker-compose PostgreSQL service if needed.
  2. Bulk-loads the cleaned / raw files into staging tables with COPY (fast, no row-by-row inserts):
        stg_projects, stg_employees        <- outputs of Tasks 1.1 & 1.3
        stg_salary_history                 <- datasets/employees_salary_history.csv
        stg_transactions                   <- datasets/transactions.json
  3. Runs 1.2_data_model.sql, which builds the star schema and SCD Type 2 dimension in pure SQL.

Prerequisites: `docker compose up -d postgres`, `pip install psycopg2-binary`, and Task 1.1/1.3
(`1.1&1.3_etl_pipeline.py`) already executed so the cleaned CSVs exist.
"""

import io
import os
import sys
import json
import logging

import pandas as pd

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, CURRENT_DIR)
from pg_common import ensure_database, connect, run_sql_file  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

REPO_ROOT = os.path.abspath(os.path.join(CURRENT_DIR, "..", "..", "..", ".."))
DATA_DIR = os.getenv("DATA_DIR") or os.path.join(REPO_ROOT, "datasets")
CLEAN_DIR = os.path.join(REPO_ROOT, "outputs", "results", "Akhilesh", "01_foundations")

# Staging tables use permissive types; 1.2_data_model.sql casts into the strict warehouse types.
STAGING_DDL = """
DROP TABLE IF EXISTS stg_projects, stg_employees, stg_salary_history, stg_transactions;

CREATE TABLE stg_projects (
    project_id TEXT, project_name TEXT, department TEXT, status TEXT,
    start_date DATE, end_date DATE, budget NUMERIC, actual_cost NUMERIC,
    project_manager_id TEXT, priority TEXT, region TEXT,
    budget_variance NUMERIC, is_over_budget BOOLEAN, duration_days NUMERIC,
    budget_utilisation_pct NUMERIC, status_category TEXT, risk_level TEXT
);
CREATE TABLE stg_employees (
    employee_id TEXT, full_name TEXT, email TEXT, department TEXT, role TEXT, level TEXT,
    hire_date DATE, salary NUMERIC, manager_id TEXT, region TEXT, status TEXT,
    years_experience NUMERIC,
    dq_missing_email BOOLEAN, dq_invalid_hire_date BOOLEAN, dq_negative_experience BOOLEAN,
    dq_self_manager BOOLEAN, dq_salary_outlier BOOLEAN, dq_status_conflict BOOLEAN
);
CREATE TABLE stg_salary_history (
    employee_id TEXT, previous_salary NUMERIC, new_salary NUMERIC,
    previous_role TEXT, new_role TEXT, previous_level TEXT, new_level TEXT,
    effective_date DATE, change_type TEXT, change_reason TEXT
);
CREATE TABLE stg_transactions (
    transaction_id TEXT, project_id TEXT, vendor_id TEXT, vendor_name TEXT, category TEXT,
    amount NUMERIC, currency TEXT, transaction_date DATE, approved_by TEXT,
    payment_status TEXT, invoice_ref TEXT, notes TEXT
);
"""


def copy_csv(conn, table: str, df: pd.DataFrame) -> int:
    """Bulk-load a DataFrame into `table` using COPY ... FROM STDIN (CSV)."""
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False)
    buf.seek(0)
    cols = ", ".join(df.columns)
    with conn.cursor() as cur:
        cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)", buf)
    return len(df)


def load_staging(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(STAGING_DDL)

    projects = pd.read_csv(os.path.join(CLEAN_DIR, "projects_clean.csv"))
    employees = pd.read_csv(os.path.join(CLEAN_DIR, "employees_clean.csv"))
    history = pd.read_csv(os.path.join(DATA_DIR, "employees_salary_history.csv"))
    with open(os.path.join(DATA_DIR, "transactions.json"), "r", encoding="utf-8") as f:
        transactions = pd.json_normalize(json.load(f))

    # Keep only the columns that exist in each staging table, in staging order
    transactions = transactions[
        ["transaction_id", "project_id", "vendor_id", "vendor_name", "category", "amount",
         "currency", "transaction_date", "approved_by", "payment_status", "invoice_ref", "notes"]
    ]

    for table, df in (
        ("stg_projects", projects),
        ("stg_employees", employees),
        ("stg_salary_history", history),
        ("stg_transactions", transactions),
    ):
        logger.info("COPY %-20s <- %6d rows", table, copy_csv(conn, table, df))
    conn.commit()


def main() -> None:
    ensure_database()
    conn = connect()
    try:
        load_staging(conn)
        sql_path = os.path.join(CURRENT_DIR, "1.2_data_model.sql")
        logger.info("Building star schema from %s", sql_path)
        run_sql_file(conn, sql_path)
        with conn.cursor() as cur:
            for t in ("dim_date", "dim_project", "dim_employee", "dim_vendor",
                      "bridge_employee_project", "fact_transactions"):
                cur.execute(f"SELECT count(*) FROM {t}")
                logger.info("%-26s %8d rows", t, cur.fetchone()[0])
            cur.execute("ANALYZE")
        conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    main()
