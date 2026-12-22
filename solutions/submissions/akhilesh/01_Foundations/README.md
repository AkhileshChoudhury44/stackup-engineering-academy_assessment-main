# Pillar 1 - Foundations

This folder contains the foundational ETL and data modelling work for the assessment.

## Files

- `1.1&1.3_etl_pipeline.py` cleans and transforms the projects and employees datasets with vectorized Pandas operations and explicit DQ audit flags.
- `1.2_data_model.sql` creates a PostgreSQL star schema with dimensions, facts, bridge table, and a pure SQL SCD Type 2 employee dimension.
- `1.2_load_warehouse.py` bulk-loads the staging tables with `COPY`, then runs `1.2_data_model.sql`. `pg_common.py` holds the shared connection helpers.
- `notebooks/exploration.ipynb` contains the exploratory data analysis notebook.

## Input Data

The ETL expects the assessment datasets folder to contain:

- `datasets/projects.csv`
- `datasets/employees.csv`

The SQL model also expects:

- `datasets/employees_salary_history.csv`
- `datasets/transactions.json`

## How to Run the Python ETL

Run this from the repository root:

```powershell
python "solutions/submissions/akhilesh/01_Foundations/1.1&1.3_etl_pipeline.py"
```

The script resolves the repository root relative to its own location (four levels up).

Optional environment variables:

- `DATA_DIR` can point to a custom datasets folder.
- `OUTPUT_DIR` can point to a custom output folder.

Example:

```powershell
$env:DATA_DIR="datasets"
$env:OUTPUT_DIR="outputs/results/Akhilesh/01_foundations"
python "solutions/submissions/akhilesh/01_Foundations/1.1&1.3_etl_pipeline.py"
```

## Python ETL Outputs

By default, the cleaned files are written to:

```text
outputs/results/Akhilesh/01_foundations/
```

Expected outputs:

- `projects_clean.csv`
- `employees_clean.csv`
- `data_quality_report.txt`

## How to Run the SQL Model

> **PostgreSQL prerequisites** (once): `docker compose up -d postgres` (service `presight-postgres`, `localhost:5432`, user `presight`, password `presight123`) and `pip install psycopg2-binary`. The loader creates the `presight_warehouse` database itself. Override the connection with the standard `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` variables.

Run from the repository root (after the Python ETL above):

```powershell
python "solutions/submissions/akhilesh/01_Foundations/1.2_load_warehouse.py"
```

## SCD Type 2 Design

The `dim_employee` table stores employee history instead of overwriting old values. When an employee's salary, role, or level changes, a new row is created with a new `valid_from` date. The previous row is closed using `valid_to`, and only the newest row has `is_current = TRUE`.

This allows analysis to answer both current-state questions and historical questions, with closed-open joins (`>= valid_from AND < valid_to`) ensuring zero transaction duplication.

## Data Quality Findings (employees.csv)

| Issue | Rows | Fix |
|:---|:---:|:---|
| Missing emails | 10 | Generated `first.last@presight.ai`, collision-free |
| Unparseable / sentinel hire dates (`-999`, `99999-01-01`) | 8 | Counted as implausible; replaced with the median hire date of the employee's level |
| Negative `years_experience` | 5 | Absolute value |
| `manager_id` equal to own `employee_id` | 1 | Reassigned to root `EMP0000` |
| Salary outside the band for the level | 3 | Replaced with the level median |
| Duplicate IDs / status conflicts | 0 | Checked; none found |

Every flagged row also carries a `dq_*` boolean column in `employees_clean.csv`.

## Warehouse Validation (1.2)

After loading, the validation queries return: no employee with more than one current row, no overlapping validity periods, 2,233 versions for 1,000 employees (plus one `UNASSIGNED` sentinel), and 5 versions at most per employee. Transaction facts resolve the approver to the SCD2 version in force on the transaction date; an approval dated before an employee's first recorded version uses that earliest version, so only the 2,444 unapproved transactions point to the sentinel key 0.
