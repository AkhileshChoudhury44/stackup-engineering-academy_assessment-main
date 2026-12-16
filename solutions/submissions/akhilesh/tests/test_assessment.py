"""
StackUp Engineering Academy — Automated Unit Test Suite
Tests core logic across Pillars 1, 2, 3, and 4 using deterministic in-memory DataFrames.
Run with: pytest solutions/submissions/Akhilesh/tests/test_assessment.py -v
"""

import os
import importlib.util
import pandas as pd
import pytest

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
SUBMISSION_ROOT = os.path.abspath(os.path.join(TESTS_DIR, ".."))


def _load(name: str, rel_path: str):
    path = os.path.join(SUBMISSION_ROOT, rel_path)
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


foundations = _load("foundations", os.path.join("01_foundations", "1.1&1.3_etl_pipeline.py"))
etl_full = _load("etl_full", os.path.join("02_sql_and_viz", "2.1_etl_full.py"))
dq_mod = _load("dq_mod", os.path.join("04_infrastructure", "4.2_dq_framework.py"))


def test_transform_projects_derived_columns():
    df = pd.DataFrame([
        {
            "project_id": "PRJ1",
            "project_name": "Alpha",
            "department": "IT",
            "status": "  in progress ",
            "start_date": "2024-01-01",
            "end_date": "2024-01-31",
            "budget": 1000.0,
            "actual_cost": 1200.0,
            "project_manager_id": "EMP1",
            "priority": "Low",
            "region": "Dubai",
        },
        {
            "project_id": "PRJ2",
            "project_name": "Beta",
            "department": "HR",
            "status": "On Hold",
            "start_date": "2024-02-01",
            "end_date": None,
            "budget": 0.0,
            "actual_cost": None,
            "project_manager_id": "EMP2",
            "priority": "High",
            "region": "Abu Dhabi",
        },
    ])
    out = foundations.transform_projects(df)
    assert out.loc[0, "budget_variance"] == 200.0
    assert bool(out.loc[0, "is_over_budget"]) is True
    assert out.loc[0, "duration_days"] == 30
    assert out.loc[0, "status"] == "In Progress"
    assert out.loc[0, "status_category"] == "Active"
    assert out.loc[0, "risk_level"] == "High"
    assert out.loc[1, "budget_utilisation_pct"] == 0.0
    assert out.loc[1, "status_category"] == "Pending"
    assert out.loc[1, "risk_level"] == "Medium"


def test_clean_employees_all_dq_fixes_and_audit_flags():
    df = pd.DataFrame([
        {
            "employee_id": "EMP1",
            "full_name": "Sara Ali",
            "email": "sara.ali@presight.ai",
            "department": "IT",
            "role": "Engineer",
            "level": "Junior",
            "hire_date": "2023-05-01",
            "salary": 15000,
            "manager_id": "EMP2",
            "region": "Dubai",
            "status": "Active",
            "years_experience": 2,
        },
        {
            "employee_id": "EMP2",
            "full_name": "Sara Ali",
            "email": "",
            "department": "IT",
            "role": "Engineer",
            "level": "Junior",
            "hire_date": "-999",
            "salary": 75000,
            "manager_id": "EMP2",
            "region": "Dubai",
            "status": "Inactive",
            "years_experience": -3,
        },
    ])
    # EMP1 is Active and reports to EMP2 (Inactive) -> triggers status conflict on EMP2
    df.loc[0, "manager_id"] = "EMP2"
    cleaned = foundations.clean_employees(df)

    assert cleaned.loc[1, "email"] == "sara.ali1@presight.ai"
    assert cleaned.loc[1, "hire_date"] == "2023-05-01"
    assert cleaned.loc[1, "years_experience"] == 3
    assert cleaned.loc[1, "manager_id"] == "EMP0000"
    assert cleaned.loc[1, "salary"] == 15000
    assert bool(cleaned.loc[1, "dq_missing_email"]) is True
    assert bool(cleaned.loc[1, "dq_invalid_hire_date"]) is True
    assert bool(cleaned.loc[1, "dq_negative_experience"]) is True
    assert bool(cleaned.loc[1, "dq_self_manager"]) is True
    assert bool(cleaned.loc[1, "dq_salary_outlier"]) is True
    assert bool(cleaned.loc[1, "dq_status_conflict"]) is True


def test_enrich_transactions_no_duplication_and_null_handling():
    txns = pd.DataFrame([
        {
            "transaction_id": "T1",
            "project_id": "P1",
            "vendor_id": "V1",
            "vendor_name": "Vendor A",
            "category": "Software",
            "amount": None,
            "currency": "AED",
            "transaction_date": "2025-02-15",
            "approved_by": None,
            "payment_status": "Pending",
        }
    ])
    projects = pd.DataFrame([{"project_id": "P1", "project_name": "Proj 1", "department": "IT"}])
    employees = pd.DataFrame([{"employee_id": "E1", "full_name": "Alice"}])

    out = etl_full.clean_and_enrich_transactions(txns, projects, employees)
    assert len(out) == 1
    assert out.loc[0, "amount_aed"] == 0.0
    assert bool(out.loc[0, "is_approved"]) is False
    assert out.loc[0, "approver_full_name"] == "Unassigned / Pending"
    assert out.loc[0, "transaction_year_month"] == "2025-02"
    assert out.loc[0, "project_name"] == "Proj 1"


def test_dq_framework_composite_pk_and_bonus_checks():
    df = pd.DataFrame([
        {"employee_id": "E1", "effective_date": "2024-01-01", "change_type": "Hire", "previous_salary": None, "new_salary": 15000, "cat": "A"},
        {"employee_id": "E1", "effective_date": "2025-01-01", "change_type": "Raise", "previous_salary": 15000, "new_salary": 18000, "cat": "A"},
        {"employee_id": "E2", "effective_date": "2024-01-01", "change_type": "Hire", "previous_salary": None, "new_salary": 16000, "cat": "A"},
    ])
    cfg = {
        "employees_salary_history": {
            "completeness_threshold": 80.0,
            "pk_columns": ["employee_id", "effective_date", "change_type"],
            "numeric_ranges": {
                "previous_salary": {"min": 0, "max": 100000, "allow_null": True},
                "new_salary": {"min": 0, "max": 100000},
            },
            "date_columns": ["effective_date"],
            "non_future_date_columns": ["effective_date"],
            "distribution_columns": {"cat": 30.0},
        }
    }
    res = dq_mod.run_data_quality_checks(df, "employees_salary_history", config=cfg)
    assert res["results"]["composite_primary_key:employee_id+effective_date+change_type"]["status"] == "PASS"
    assert res["results"]["numeric_range:previous_salary"]["status"] == "PASS"
    assert res["results"]["distribution:cat"]["status"] == "FAIL"
