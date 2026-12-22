# Pillar 4: Infrastructure & Governance

**Candidate:** Akhilesh  
**Assessment:** StackUp Engineering Academy — Data Engineering Assessment

---

## Deliverables in this Directory

This directory contains the production containerisation, enterprise data quality framework, and regulatory data governance documentation for Pillar 4:

1. **`4.1_Dockerfile`**: Multi-stage production Dockerfile based on `python:3.11-slim`, non-root execution (`appuser`), and dependencies installed from the pinned `requirements.txt` (`pandas==2.2.2`, `numpy==1.26.4`). Measured image size is about 441 MB (most of it is the base image plus pandas/numpy); the `.dockerignore` keeps `outputs/` and the 35 MB event stream out of the build.
2. **`docker-compose.override.yml`** *(Repo Root)*: Docker Compose override configuration (Task 4.1 Bonus) providing single-command execution via `docker-compose run etl` with automated volume mounting to `./outputs`.
3. **`4.2_dq_framework.py`**: Configurable Data Quality Framework driven by `DQ_CONFIG` (or an external YAML/JSON file via `DQ_CONFIG_PATH`). Checks: completeness, uniqueness (single and composite keys), numeric range, date validity, date ordering, non-negative, salary-vs-level band, referential integrity and permitted values, plus bonus outlier (3-sigma), distribution and freshness checks.
4. **`4.3_data_governance_document.md`**: Enterprise Data Governance Framework comprehensively cataloging all 45 columns across the four datasets, with PII classifications, UAE PDPL / GDPR mappings, a 10-year compensation retention policy (to be confirmed by Legal), an RBAC matrix and a lineage diagram. A copy is at `outputs/data_governance_document.md`, the path the task requires.
5. **`requirements.txt`**: Pinned runtime dependencies (pandas, numpy) installed by the Dockerfile.
6. **`README.md`**: Infrastructure documentation and execution guide.

---

## 1. Multi-Stage Production Container (`4.1_Dockerfile` & `docker-compose.override.yml`)

### Build & Run via Docker CLI
From the repository root:
```powershell
docker build -f solutions/submissions/akhilesh/04_infrastructure/4.1_Dockerfile -t presight-etl:latest .
docker run --rm -v "${PWD}/outputs:/app/outputs" presight-etl:latest
```

### Build & Run via Docker Compose (Task 4.1 Bonus)
```powershell
docker-compose run etl
# or
docker compose run etl
```

### Key Engineering Highlights
- **Multi-stage build:** Stage 1 installs the pinned wheels into `/install`; Stage 2 copies only that prefix (no pip cache, no compiler).
- **Security hardening:** Runs as non-root `appuser`; only `/app/outputs` is writable.
- **Healthcheck & entrypoint:** Python healthcheck; default command runs `solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py`.
- **Tested:** `docker build` succeeds and `docker compose run etl` processes the 50,000 transactions in 1–5 s depending on volume I/O (about 10 s including container start-up) and writes all outputs to the mounted `outputs/` folder.
- **Compose override:** `docker-compose.override.yml` (repo root) builds from `4.1_Dockerfile` and mounts `./outputs`.

---

## 2. Configurable Data Quality Framework (`4.2_dq_framework.py`)

### Execution
Run directly in Python:
```powershell
python solutions/submissions/akhilesh/04_infrastructure/4.2_dq_framework.py
```

### Supported Data Quality Dimensions
1. **Completeness:** Validates non-null cell ratios against configurable percentage thresholds (e.g. $\ge 85\%$, $\ge 90\%$, $\ge 95\%$).
2. **Uniqueness:** Validates primary key and composite candidate key uniqueness without nulls or duplicates.
3. **Validity (Numeric Ranges):** Enforces bounds on budgets, salaries ($1,000 \le \text{salary} \le 250,000$), and non-negative transaction amounts.
4. **Validity (Date Parsing):** Validates date format parseability on `start_date`, `end_date`, `hire_date`, `effective_date`, `transaction_date`.
5. **Consistency:** Date ordering ($\text{start\_date} \le \text{end\_date}$), non-negative values, and salary inside the configured band for the employee's level.
6. **Referential Integrity:** Verifies child-to-parent foreign key relationships without orphaned records across projects, employees, and transactions.
7. **Permitted Value Sets:** Validates categorical domain conformity (e.g. project priorities, payment statuses, organizational levels).

### Framework Design & Outputs
- **Declarative Configuration (`DQ_CONFIG`):** Rules and thresholds are defined in a configuration dictionary rather than hardcoded in pipeline logic.
- **Alerting & Return Format:** Logs `WARNING` for any failing check; returns a standardized results dictionary with `dataset_name`, `checks_run`, `checks_passed`, `checks_failed`, and check details.
- **Markdown Reports:** Generates single, human-readable markdown audit reports per dataset directly in `outputs/results/Akhilesh/04_infrastructure/`:
  - `dq_report_projects.md`
  - `dq_report_employees.md`
  - `dq_report_transactions.md`
  - `dq_report_employees_salary_history.md`

---

## 3. Enterprise Data Governance Framework (`4.3_data_governance_document.md`)

- **Column coverage:** All 45 columns across `projects.csv` (11), `employees.csv` (12), `transactions.json` (12), and `employees_salary_history.csv` (10), checked against the real file headers.
- **Regulatory Framework:** Compliance with UAE Federal Decree Law No. 45/2021 (UAE PDPL), EU GDPR, and ISO/IEC 27001.
- **Retention schedule:** 10 years for compensation history (conservative policy, Legal to confirm the statutory period) and 7 years for financial transactions.
- **Security & Access Control:** Complete Role-Based Access Control (RBAC) matrix for Data Engineer, BI Analyst, Finance, HR and Executive personas. Salary history is open to HR only.
