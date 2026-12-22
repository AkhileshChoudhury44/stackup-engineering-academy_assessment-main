"""
StackUp Engineering Academy — Data Engineering Assessment
Pillar 1: Foundations (Tasks 1.1 & 1.3)
Trainee: Akhilesh
File: 1.1&1.3_etl_pipeline.py
"""

import os
import logging
import numpy as np
import pandas as pd
from datetime import datetime

# ── Logging setup ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

# ── Paths ──────────────────────────────────────────────────────────────────────
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
# Navigate to repo root (three levels up from solutions/submissions/akhilesh/01_Foundations)
REPO_ROOT = os.path.abspath(os.path.join(CURRENT_DIR, "..", "..", "..", ".."))
DATA_DIR = os.getenv("DATA_DIR") or os.path.join(REPO_ROOT, "datasets")
OUTPUT_DIR = os.getenv("OUTPUT_DIR") or os.path.join(REPO_ROOT, "outputs", "results", "Akhilesh", "01_foundations")
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ==============================================================================
# TASK 1.1 — Load and transform projects.csv
# ==============================================================================

def load_projects(filepath: str) -> pd.DataFrame:
    """
    Load projects.csv into a DataFrame.

    TODO:
      - Load the CSV
      - Parse date columns correctly (start_date, end_date)
      - Add a derived column: budget_variance = actual_cost - budget
      - Add a derived column: is_over_budget (True/False)
      - Add a derived column: duration_days (end_date - start_date, where available)
      - Return the cleaned DataFrame
    """
    logger.info("Loading projects data from: %s", filepath)
    df = pd.read_csv(filepath)
    
    # Clean budget and actual_cost (replace nulls with 0 first to ensure proper numeric calculation)
    df['budget'] = pd.to_numeric(df['budget'], errors='coerce').fillna(0.0)
    df['actual_cost'] = pd.to_numeric(df['actual_cost'], errors='coerce').fillna(0.0)
    
    # Parse dates
    df['start_date'] = pd.to_datetime(df['start_date'], errors='coerce')
    df['end_date'] = pd.to_datetime(df['end_date'], errors='coerce')

    # Add derived columns per load_projects specification in etl_starter.py
    df['budget_variance'] = df['actual_cost'] - df['budget']
    df['is_over_budget'] = df['actual_cost'] > df['budget']
    df['duration_days'] = (df['end_date'] - df['start_date']).dt.days
    
    return df


def transform_projects(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply business logic transformations to the projects DataFrame.

    TODO:
      - Standardise the 'status' column values (strip whitespace, title case)
      - Replace any missing budget or actual_cost values with 0
      - Add a 'status_category' column: group statuses into
        ['Active', 'Closed', 'Pending'] using the mapping below:
          Active  → In Progress
          Closed  → Completed
          Pending → Not Started, On Hold
      - Add 'budget_utilisation_pct' (actual_cost / budget * 100) per Task 1.1
      - Add 'risk_level' (High / Medium / Low) based on combined priority and budget logic
      - Return the transformed DataFrame
    """
    logger.info("Transforming projects data (Vectorized)...")
    df = df.copy()

    # Ensure baseline numeric types and derived columns are present
    df['budget'] = pd.to_numeric(df.get('budget', 0.0), errors='coerce').fillna(0.0)
    df['actual_cost'] = pd.to_numeric(df.get('actual_cost', 0.0), errors='coerce').fillna(0.0)
    if 'budget_variance' not in df.columns:
        df['budget_variance'] = df['actual_cost'] - df['budget']
    if 'is_over_budget' not in df.columns:
        df['is_over_budget'] = df['actual_cost'] > df['budget']
    if 'duration_days' not in df.columns and 'start_date' in df.columns and 'end_date' in df.columns:
        s_date = pd.to_datetime(df['start_date'], errors='coerce')
        e_date = pd.to_datetime(df['end_date'], errors='coerce')
        df['duration_days'] = (e_date - s_date).dt.days

    # 4. budget_utilisation_pct = actual_cost / budget * 100 (handle div-by-zero safely)
    df['budget_utilisation_pct'] = np.where(
        df['budget'] > 0,
        ((df['actual_cost'] / df['budget']) * 100.0).round(2),
        0.0
    )

    # 5. Standardise status column values (strip whitespace, title case, safe null handling)
    df['status'] = df['status'].fillna('Not Started').astype(str).str.strip().str.title()

    # 6. Map status to status_category
    status_map = {
        "In Progress": "Active",
        "Completed": "Closed",
        "Not Started": "Pending",
        "On Hold": "Pending"
    }
    df['status_category'] = df['status'].map(status_map).fillna("Pending")

    # 7. Add derived risk_level based on combined logic:
    # High: priority == 'Critical' OR is_over_budget == True
    # Medium: priority == 'High' OR budget_utilisation_pct > 90
    # Low: otherwise
    conditions = [
        (df['priority'] == 'Critical') | (df['is_over_budget'] == True),
        (df['priority'] == 'High') | (df['budget_utilisation_pct'] > 90.0)
    ]
    choices = ['High', 'Medium']
    df['risk_level'] = np.select(conditions, choices, default='Low')

    logger.info("Transformed projects: %d rows, %d columns", len(df), len(df.columns))
    return df


# ==============================================================================
# TASK 1.3 — Data quality detection and fixing in employees.csv
# ==============================================================================

def load_employees(filepath: str) -> pd.DataFrame:
    """
    Load employees.csv and log a baseline quality summary.
    """
    logger.info("Loading employees data from: %s", filepath)
    df = pd.read_csv(filepath)
    null_counts = df.isna().sum().to_dict()
    logger.info("Raw employee count: %d rows", len(df))
    logger.info("Null counts per column: %s", null_counts)
    return df


def clean_employees(df: pd.DataFrame) -> pd.DataFrame:
    """
    Find and fix ALL data quality issues across employees.csv using vectorized logic.
    Returns cleaned DataFrame (matching etl_starter.py contract).
    The detailed dq_report dictionary is attached to df.attrs['dq_report'].
    """
    logger.info("Detecting and fixing data quality issues in employees.csv...")
    df = df.copy()
    dq_report = {}

    # ── Baseline Check: Vectorised missing/blank counts across required columns ──
    required_cols = ['employee_id', 'full_name', 'email', 'department', 'role', 'level', 'hire_date', 'salary', 'status']
    for col in required_cols:
        col_missing = int((df[col].isna() | df[col].astype(str).str.strip().eq('')).sum())
        if col_missing > 0:
            logger.info("Baseline missing/blank values in '%s': %d", col, col_missing)

    # ── Issue 1: Missing or blank emails ──────────────────────────────────────
    missing_email_mask = df['email'].isna() | df['email'].astype(str).str.strip().eq('')
    count_missing_email = int(missing_email_mask.sum())
    dq_report['missing_emails'] = count_missing_email
    df['dq_missing_email'] = missing_email_mask
    logger.info("DQ Issue 1 - Missing emails detected: %d", count_missing_email)

    # Vectorised base local-part derivation + collision-free suffixing
    if count_missing_email > 0:
        existing_emails = set(df.loc[~missing_email_mask, 'email'].astype(str).str.lower().str.strip().unique())
        cleaned_names = (
            df.loc[missing_email_mask, 'full_name']
            .fillna('')
            .astype(str)
            .str.lower()
            .str.replace(r'[^a-z\s]', '', regex=True)
            .str.strip()
        )
        parts = cleaned_names.str.split()
        fallback_ids = 'employee_' + df.loc[missing_email_mask, 'employee_id'].astype(str).str.lower()
        base_locals = parts.apply(
            lambda p: f"{p[0]}.{p[-1]}" if len(p) >= 2 else (p[0] if len(p) == 1 else '')
        )
        base_locals = base_locals.where(base_locals.ne(''), fallback_ids)

        resolved_emails = []
        for base_local in base_locals:
            candidate = f"{base_local}@presight.ai"
            suffix = 1
            while candidate in existing_emails:
                candidate = f"{base_local}{suffix}@presight.ai"
                suffix += 1
            existing_emails.add(candidate)
            resolved_emails.append(candidate)

        df.loc[missing_email_mask, 'email'] = resolved_emails

    # ── Issue 2 & 3: Invalid / Unparseable & Implausible hire dates ───────────
    parsed_dates = pd.to_datetime(df['hire_date'], errors='coerce')
    unparseable_mask = parsed_dates.isna() & df['hire_date'].notna()
    # Sentinel-style values that cannot parse ('-999', '99999-01-01') are implausible, not just malformed;
    # genuinely malformed strings (e.g. 'N/A', '31/31/2020') stay in the "invalid" bucket.
    raw_dates = df['hire_date'].astype(str).str.strip()
    sentinel_mask = unparseable_mask & raw_dates.str.match(r'^(-?\d+|\d{5,}-.*)$')
    invalid_dates_mask = unparseable_mask & ~sentinel_mask
    implausible_mask = (
        (parsed_dates < pd.Timestamp('1990-01-01'))
        | (parsed_dates > pd.Timestamp.now())
        | sentinel_mask
    )
    bad_dates_mask = parsed_dates.isna() | implausible_mask

    count_invalid_dates = int(invalid_dates_mask.sum())
    count_implausible = int(implausible_mask.sum())
    dq_report['invalid_hire_dates'] = count_invalid_dates
    dq_report['implausible_hire_dates'] = count_implausible
    df['dq_invalid_hire_date'] = invalid_dates_mask | implausible_mask
    logger.info("DQ Issue 2 - Invalid hire dates detected: %d", count_invalid_dates)
    logger.info("DQ Issue 3 - Implausible hire dates detected: %d", count_implausible)

    # Mask bad dates BEFORE computing medians so implausible values cannot skew imputation
    valid_dates = parsed_dates.mask(bad_dates_mask)
    global_median_hire = valid_dates.dropna().median()
    level_medians = valid_dates.groupby(df['level']).median()
    imputed_dates = df['level'].map(level_medians).fillna(global_median_hire)
    df['hire_date'] = valid_dates.fillna(imputed_dates)

    # ── Issue 4: Negative years of experience ─────────────────────────────────
    numeric_exp = pd.to_numeric(df['years_experience'], errors='coerce')
    neg_exp_mask = numeric_exp < 0
    count_neg_exp = int(neg_exp_mask.sum())
    dq_report['negative_years_experience'] = count_neg_exp
    df['dq_negative_experience'] = neg_exp_mask
    logger.info("DQ Issue 4 - Negative years of experience detected: %d", count_neg_exp)
    
    # Fix: Take absolute value of years of experience
    df['years_experience'] = numeric_exp.abs().fillna(0).astype(int)

    # ── Issue 5: Self-referencing manager_id ──────────────────────────────────
    self_mgr_mask = df['employee_id'] == df['manager_id']
    count_self_mgr = int(self_mgr_mask.sum())
    dq_report['employee_is_own_manager'] = count_self_mgr
    df['dq_self_manager'] = self_mgr_mask
    logger.info("DQ Issue 5 - Self-referencing managers detected: %d", count_self_mgr)
    
    # Fix: Reset self-manager to company root executive 'EMP0000'
    df.loc[self_mgr_mask, 'manager_id'] = 'EMP0000'

    # ── Issue 6: Salary vs Level mismatches (outliers across all levels) ─────
    numeric_salary = pd.to_numeric(df['salary'], errors='coerce')
    level_bounds = {
        'Junior': (8_000, 25_000),
        'Mid': (14_000, 32_000),
        'Senior': (22_000, 45_000),
        'Lead': (32_000, 60_000),
        'Director': (45_000, 90_000),
    }
    min_bound = df['level'].map({k: v[0] for k, v in level_bounds.items()}).fillna(1_000)
    max_bound = df['level'].map({k: v[1] for k, v in level_bounds.items()}).fillna(250_000)
    salary_mismatch_mask = (
        numeric_salary.isna()
        | (numeric_salary <= 0)
        | (numeric_salary < min_bound)
        | (numeric_salary > max_bound)
    )
    count_salary_mismatch = int(salary_mismatch_mask.sum())
    dq_report['salary_level_mismatches'] = count_salary_mismatch
    df['dq_salary_outlier'] = salary_mismatch_mask
    df['salary'] = numeric_salary.astype(float)
    if count_salary_mismatch > 0:
        logger.info("DQ Issue 6 - Salary/level outliers detected: %d", count_salary_mismatch)
        # Fix: Adjust to clean median salary per level (fallback to global valid median)
        valid_salaries = df.loc[~salary_mismatch_mask, 'salary']
        level_sal_medians = valid_salaries.groupby(df.loc[~salary_mismatch_mask, 'level']).median()
        fallback_sal = valid_salaries.median()
        df.loc[salary_mismatch_mask, 'salary'] = (
            df.loc[salary_mismatch_mask, 'level'].map(level_sal_medians).fillna(fallback_sal)
        )
    df['salary'] = df['salary'].round(0).astype(int)

    # ── Issue 7: Duplicate employee IDs & Status Conflicts ───────────────────
    dup_id_mask = df['employee_id'].duplicated()
    count_dups = int(dup_id_mask.sum())
    dq_report['duplicate_employee_ids'] = count_dups
    if count_dups > 0:
        logger.info("DQ Issue 7 - Duplicate employee IDs detected: %d", count_dups)
        df = df.drop_duplicates(subset=['employee_id'], keep='first').copy()

    # Check status conflicts: invalid status values OR inactive/terminated employees managing active staff
    valid_statuses = {'Active', 'Inactive', 'On Leave', 'Terminated'}
    active_manager_ids = set(df.loc[df['status'] == 'Active', 'manager_id'].dropna().unique())
    inactive_mgr_conflict = (df['status'] != 'Active') & df['employee_id'].isin(active_manager_ids)
    invalid_status_mask = ~df['status'].isin(valid_statuses)
    status_conflict_mask = inactive_mgr_conflict | invalid_status_mask
    count_status_conflicts = int(status_conflict_mask.sum())
    dq_report['status_conflicts'] = count_status_conflicts
    df['dq_status_conflict'] = status_conflict_mask
    logger.info("DQ Issue 8 - Status conflicts detected (inactive managers / invalid status): %d", count_status_conflicts)
    if invalid_status_mask.any():
        df.loc[invalid_status_mask, 'status'] = 'Inactive'

    # Formatting: Convert hire_date to string YYYY-MM-DD
    df['hire_date'] = df['hire_date'].dt.strftime('%Y-%m-%d')

    # Order the 12 canonical schema columns first, followed by explicit DQ audit flags
    canonical_columns = [
        'employee_id', 'full_name', 'email', 'department', 'role',
        'level', 'hire_date', 'salary', 'manager_id', 'region',
        'status', 'years_experience'
    ]
    dq_flag_columns = [
        'dq_missing_email', 'dq_invalid_hire_date', 'dq_negative_experience',
        'dq_self_manager', 'dq_salary_outlier', 'dq_status_conflict'
    ]
    df = df[canonical_columns + dq_flag_columns]
    df.attrs['dq_report'] = dq_report

    logger.info("Employee cleaning complete. Total cleaned records: %d", len(df))
    return df


# ==============================================================================
# PIPELINE EXECUTION
# ==============================================================================

def run_foundations_pipeline():
    logger.info("=" * 60)
    logger.info("Starting Pillar 1 Foundations Pipeline")
    logger.info("=" * 60)

    # Task 1.1: Projects
    projects_file = os.path.join(DATA_DIR, "projects.csv")
    raw_projects = load_projects(projects_file)
    clean_proj = transform_projects(raw_projects)
    proj_out_path = os.path.join(OUTPUT_DIR, "projects_clean.csv")
    clean_proj.to_csv(proj_out_path, index=False)
    logger.info("Wrote clean projects to: %s", proj_out_path)

    # Task 1.3: Employees
    employees_file = os.path.join(DATA_DIR, "employees.csv")
    raw_employees = load_employees(employees_file)
    clean_emp = clean_employees(raw_employees)
    dq_report = clean_emp.attrs.get('dq_report', {})
    emp_out_path = os.path.join(OUTPUT_DIR, "employees_clean.csv")
    clean_emp.to_csv(emp_out_path, index=False)
    logger.info("Wrote clean employees to: %s", emp_out_path)

    # Mirror to root outputs/ directory
    root_outputs = os.path.join(REPO_ROOT, "outputs")
    os.makedirs(root_outputs, exist_ok=True)
    try:
        clean_proj.to_csv(os.path.join(root_outputs, "projects_clean.csv"), index=False)
        clean_emp.to_csv(os.path.join(root_outputs, "employees_clean.csv"), index=False)
    except Exception:
        pass

    # Summary report
    summary_path = os.path.join(OUTPUT_DIR, "data_quality_report.txt")
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write(f"Data Quality Report - Generated {datetime.now().isoformat()}\n")
        f.write("=" * 60 + "\n\n")
        f.write(f"Projects processed: {len(clean_proj)}\n")
        f.write(f"Employees processed: {len(clean_emp)}\n\n")
        f.write("Employee DQ Issues Identified & Remediated:\n")
        for issue, count in dq_report.items():
            f.write(f"  - {issue}: {count} rows fixed\n")
    logger.info("Wrote quality report to: %s", summary_path)
    logger.info("Pillar 1 Foundations Pipeline complete!")


if __name__ == "__main__":
    run_foundations_pipeline()
