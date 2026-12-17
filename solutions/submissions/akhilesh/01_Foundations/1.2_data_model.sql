-- =============================================================
-- StackUp Engineering Academy — Data Engineering Assessment
-- Pillar 1: Foundations — Task 1.2: Star Schema with SCD Type 2
-- Trainee: Akhilesh
-- Database target: DuckDB (DDL is ANSI-SQL compatible; ingestion uses DuckDB read_csv_auto / read_json_auto)
-- File: 1.2_data_model.sql
-- =============================================================

-- ===========================================================================
-- SECTION 1 — Star Schema DDL Design
-- ===========================================================================

-- Rebuild the schema cleanly when this script is run again in DuckDB.
DROP TABLE IF EXISTS fact_transactions;
DROP TABLE IF EXISTS bridge_employee_project;
DROP TABLE IF EXISTS dim_vendor;
DROP TABLE IF EXISTS dim_employee;
DROP TABLE IF EXISTS dim_project;
DROP TABLE IF EXISTS dim_date;

-- ---------------------------------------------------------------------------
-- 1. dim_date
-- Design Rationale:
-- Pre-calculating calendar attributes in a dedicated date dimension eliminates
-- expensive date math and week/month formatting in downstream analytical queries.
-- Joined to facts via integer date keys (YYYYMMDD).
-- ---------------------------------------------------------------------------
CREATE TABLE dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name VARCHAR(20) NOT NULL,
    week SMALLINT NOT NULL,
    day SMALLINT NOT NULL,
    day_of_week VARCHAR(15) NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

-- ---------------------------------------------------------------------------
-- 2. dim_project
-- Design Rationale:
-- One row per project natural key (project_id) with an integer surrogate key
-- (project_key). Stores cleaned project attributes, budget/actual measures,
-- derived variance/utilisation metrics, and project_manager_id for manager joins.
-- ---------------------------------------------------------------------------
CREATE TABLE dim_project (
    project_key INTEGER PRIMARY KEY,
    project_id VARCHAR(50) NOT NULL UNIQUE,
    project_name VARCHAR(255) NOT NULL,
    department VARCHAR(100) NOT NULL,
    status VARCHAR(50) NOT NULL,
    status_category VARCHAR(50) NOT NULL,
    start_date DATE,
    end_date DATE,
    duration_days INTEGER,
    budget DECIMAL(15, 2) DEFAULT 0.0,
    actual_cost DECIMAL(15, 2) DEFAULT 0.0,
    budget_variance DECIMAL(15, 2) DEFAULT 0.0,
    is_over_budget BOOLEAN DEFAULT FALSE,
    budget_utilisation_pct DECIMAL(12, 2) DEFAULT 0.0,
    risk_level VARCHAR(20) DEFAULT 'Low',
    priority VARCHAR(50),
    region VARCHAR(100),
    project_manager_id VARCHAR(50)
);

-- ---------------------------------------------------------------------------
-- 3. dim_employee (Slowly Changing Dimension Type 2)
-- Design Rationale:
-- Preserves salary, role, level, and department history without overwriting
-- prior versions. Uses closed-open [valid_from, valid_to) intervals with sentinel
-- DATE '9999-12-31' and is_current = TRUE for active records.
-- ---------------------------------------------------------------------------
CREATE TABLE dim_employee (
    employee_key INTEGER PRIMARY KEY,
    employee_id VARCHAR(50) NOT NULL,
    full_name VARCHAR(255) NOT NULL,
    email VARCHAR(255),
    department VARCHAR(100) NOT NULL,
    role VARCHAR(150) NOT NULL,
    level VARCHAR(50) NOT NULL,
    salary DECIMAL(14, 2) NOT NULL,
    manager_id VARCHAR(50),
    region VARCHAR(100),
    hire_date DATE,
    years_experience INTEGER,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    change_reason VARCHAR(255) DEFAULT 'Current Snapshot',
    UNIQUE (employee_id, valid_from),
    CHECK (valid_from <= valid_to)
);

-- ---------------------------------------------------------------------------
-- 4. dim_vendor
-- Design Rationale:
-- Separates vendor attributes from the 50K-row transaction fact grain so
-- concentration risk and vendor spend aggregations avoid scanning repeated strings.
-- ---------------------------------------------------------------------------
CREATE TABLE dim_vendor (
    vendor_key INTEGER PRIMARY KEY,
    vendor_id VARCHAR(50) NOT NULL UNIQUE,
    vendor_name VARCHAR(255) NOT NULL,
    vendor_category VARCHAR(100)
);

-- ---------------------------------------------------------------------------
-- 5. bridge_employee_project
-- Design Rationale:
-- Models the many-to-many relationship between employees and projects
-- (e.g., project managers and assigned team members) independently of transaction facts.
-- ---------------------------------------------------------------------------
CREATE TABLE bridge_employee_project (
    bridge_key INTEGER PRIMARY KEY,
    project_key INTEGER NOT NULL REFERENCES dim_project(project_key),
    employee_key INTEGER NOT NULL REFERENCES dim_employee(employee_key),
    role_in_project VARCHAR(100) DEFAULT 'Project Manager',
    allocation_pct DECIMAL(5, 2) DEFAULT 100.0
);

-- ---------------------------------------------------------------------------
-- 6. fact_transactions
-- Design Rationale:
-- Central transactional fact table at one row per financial transaction.
-- Links to dim_project, dim_employee (SCD2 version effective on transaction_date,
-- or sentinel 0 for unapproved rows), dim_vendor, and dim_date.
-- ---------------------------------------------------------------------------
CREATE TABLE fact_transactions (
    transaction_key BIGINT PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL UNIQUE,
    project_key INTEGER NOT NULL REFERENCES dim_project(project_key),
    employee_key INTEGER NOT NULL REFERENCES dim_employee(employee_key),
    vendor_key INTEGER NOT NULL REFERENCES dim_vendor(vendor_key),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    amount DECIMAL(16, 2) NOT NULL,
    currency VARCHAR(10) DEFAULT 'AED',
    amount_aed DECIMAL(16, 2) NOT NULL,
    category VARCHAR(100) NOT NULL,
    payment_status VARCHAR(50) NOT NULL,
    invoice_ref VARCHAR(100),
    is_approved BOOLEAN NOT NULL DEFAULT FALSE,
    transaction_date DATE NOT NULL
);

CREATE INDEX idx_fact_transactions_date ON fact_transactions(date_key);
CREATE INDEX idx_fact_transactions_project ON fact_transactions(project_key);
CREATE INDEX idx_fact_transactions_vendor ON fact_transactions(vendor_key);
CREATE INDEX idx_dim_employee_current ON dim_employee(employee_id, is_current);


-- ===========================================================================
-- SECTION 2 — Data Ingestion & Pure SQL SCD Type 2 Population
-- ===========================================================================

-- 1. Populate dim_date (2020 through 2026)
INSERT INTO dim_date (
    date_key, full_date, year, quarter, month, month_name,
    week, day, day_of_week, is_weekend
)
SELECT
    CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
    CAST(d AS DATE) AS full_date,
    EXTRACT(year FROM d) AS year,
    EXTRACT(quarter FROM d) AS quarter,
    EXTRACT(month FROM d) AS month,
    strftime(d, '%B') AS month_name,
    EXTRACT(week FROM d) AS week,
    EXTRACT(day FROM d) AS day,
    strftime(d, '%A') AS day_of_week,
    CASE WHEN EXTRACT(dayofweek FROM d) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend
FROM (
    SELECT UNNEST(generate_series(DATE '2020-01-01', DATE '2026-12-31', INTERVAL '1 DAY')) AS d
) cal;

-- 2. Populate dim_project from Pillar 1 cleaned output
INSERT INTO dim_project (
    project_key, project_id, project_name, department, status, status_category,
    start_date, end_date, duration_days, budget, actual_cost, budget_variance,
    is_over_budget, budget_utilisation_pct, risk_level, priority, region, project_manager_id
)
SELECT
    ROW_NUMBER() OVER (ORDER BY project_id) AS project_key,
    project_id,
    COALESCE(project_name, 'Unnamed Project') AS project_name,
    COALESCE(department, 'General') AS department,
    COALESCE(TRIM(status), 'Unknown') AS status,
    COALESCE(status_category, 'Pending') AS status_category,
    TRY_CAST(start_date AS DATE) AS start_date,
    TRY_CAST(end_date AS DATE) AS end_date,
    TRY_CAST(duration_days AS INTEGER) AS duration_days,
    COALESCE(TRY_CAST(budget AS DECIMAL(15,2)), 0.0) AS budget,
    COALESCE(TRY_CAST(actual_cost AS DECIMAL(15,2)), 0.0) AS actual_cost,
    COALESCE(TRY_CAST(budget_variance AS DECIMAL(15,2)), 0.0) AS budget_variance,
    COALESCE(TRY_CAST(is_over_budget AS BOOLEAN), FALSE) AS is_over_budget,
    COALESCE(TRY_CAST(budget_utilisation_pct AS DECIMAL(12,2)), 0.0) AS budget_utilisation_pct,
    COALESCE(risk_level, 'Low') AS risk_level,
    priority,
    region,
    project_manager_id
FROM read_csv_auto('outputs/results/Akhilesh/01_foundations/projects_clean.csv');

-- 3. Populate dim_employee (Sentinel 0 + Pure SQL SCD Type 2)
INSERT INTO dim_employee (
    employee_key, employee_id, full_name, email, department, role, level,
    salary, manager_id, region, hire_date, years_experience,
    valid_from, valid_to, is_current, change_reason
)
VALUES (
    0, 'UNASSIGNED', 'Unassigned / Pending', 'unassigned@presight.ai',
    'Unassigned', 'Unassigned', 'N/A', 0.00, NULL, 'N/A', NULL, 0,
    DATE '1900-01-01', DATE '1900-01-01', FALSE, 'Sentinel Unknown Member'
);

INSERT INTO dim_employee (
    employee_key, employee_id, full_name, email, department, role, level,
    salary, manager_id, region, hire_date, years_experience,
    valid_from, valid_to, is_current, change_reason
)
WITH clean_employees AS (
    SELECT *
    FROM read_csv_auto('outputs/results/Akhilesh/01_foundations/employees_clean.csv')
),
raw_history AS (
    SELECT
        employee_id, full_name, email, department, role, level, salary,
        manager_id, region, hire_date, years_experience, valid_from, change_reason,
        ROW_NUMBER() OVER (
            PARTITION BY employee_id
            ORDER BY valid_from DESC, salary DESC
        ) AS rn_desc
    FROM (
        SELECT
            h.employee_id,
            COALESCE(e.full_name, 'Staff Member') AS full_name,
            COALESCE(e.email, 'unknown@presight.ai') AS email,
            COALESCE(e.department, 'Engineering') AS department,
            COALESCE(h.new_role, 'Staff') AS role,
            COALESCE(h.new_level, 'Mid') AS level,
            COALESCE(TRY_CAST(h.new_salary AS DECIMAL(14,2)), 0.0) AS salary,
            e.manager_id,
            COALESCE(e.region, 'Abu Dhabi') AS region,
            TRY_CAST(e.hire_date AS DATE) AS hire_date,
            COALESCE(TRY_CAST(e.years_experience AS INTEGER), 0) AS years_experience,
            CAST(h.effective_date AS DATE) AS valid_from,
            COALESCE(h.change_reason, 'Historical Revision') AS change_reason,
            ROW_NUMBER() OVER (
                PARTITION BY h.employee_id, CAST(h.effective_date AS DATE)
                ORDER BY TRY_CAST(h.new_salary AS DECIMAL(14,2)) DESC
            ) AS same_day_rn
        FROM read_csv_auto('datasets/employees_salary_history.csv') h
        LEFT JOIN clean_employees e ON h.employee_id = e.employee_id
    ) sub
    WHERE same_day_rn = 1
),
latest_history AS (
    SELECT * FROM raw_history WHERE rn_desc = 1
),
current_records AS (
    -- Include employees with no history, or whose current state differs from latest history
    SELECT
        e.employee_id,
        COALESCE(e.full_name, 'Staff Member') AS full_name,
        COALESCE(e.email, 'unknown@presight.ai') AS email,
        COALESCE(e.department, 'Engineering') AS department,
        COALESCE(e.role, 'Staff') AS role,
        COALESCE(e.level, 'Mid') AS level,
        COALESCE(TRY_CAST(e.salary AS DECIMAL(14,2)), 0.0) AS salary,
        e.manager_id,
        COALESCE(e.region, 'Abu Dhabi') AS region,
        TRY_CAST(e.hire_date AS DATE) AS hire_date,
        COALESCE(TRY_CAST(e.years_experience AS INTEGER), 0) AS years_experience,
        CASE
            WHEN lh.employee_id IS NOT NULL THEN CAST(lh.valid_from + INTERVAL '1 DAY' AS DATE)
            ELSE COALESCE(TRY_CAST(e.hire_date AS DATE), DATE '2020-01-01')
        END AS valid_from,
        CASE
            WHEN lh.employee_id IS NOT NULL THEN 'Current Position Adjustment'
            ELSE 'Initial Hire'
        END AS change_reason,
        TRUE AS is_current_flag
    FROM clean_employees e
    LEFT JOIN latest_history lh ON e.employee_id = lh.employee_id
    WHERE lh.employee_id IS NULL
       OR COALESCE(TRY_CAST(e.salary AS DECIMAL(14,2)), 0.0) != lh.salary
       OR COALESCE(e.role, 'Staff') != lh.role
       OR COALESCE(e.level, 'Mid') != lh.level
),
all_versions AS (
    SELECT
        employee_id, full_name, email, department, role, level, salary,
        manager_id, region, hire_date, years_experience, valid_from, change_reason,
        FALSE AS is_current_flag
    FROM raw_history
    UNION ALL
    SELECT * FROM current_records
),
dated AS (
    SELECT
        *,
        LEAD(valid_from) OVER (
            PARTITION BY employee_id
            ORDER BY valid_from ASC, is_current_flag ASC, salary ASC
        ) AS next_valid_from
    FROM all_versions
)
SELECT
    ROW_NUMBER() OVER (ORDER BY employee_id, valid_from, is_current_flag, salary) AS employee_key,
    employee_id, full_name, email, department, role, level, salary,
    manager_id, region, hire_date, years_experience,
    CAST(valid_from AS DATE) AS valid_from,
    CAST(COALESCE(next_valid_from, DATE '9999-12-31') AS DATE) AS valid_to,
    next_valid_from IS NULL AS is_current,
    change_reason
FROM dated;

-- 4. Populate dim_vendor
INSERT INTO dim_vendor (vendor_key, vendor_id, vendor_name, vendor_category)
SELECT
    ROW_NUMBER() OVER (ORDER BY vendor_id) AS vendor_key,
    vendor_id,
    vendor_name,
    vendor_category
FROM (
    SELECT
        vendor_id,
        COALESCE(ANY_VALUE(vendor_name), 'Unknown Vendor') AS vendor_name,
        ANY_VALUE(category) AS vendor_category
    FROM read_json_auto('datasets/transactions.json')
    WHERE vendor_id IS NOT NULL AND TRIM(vendor_id) != ''
    GROUP BY vendor_id
) v;

-- 5. Populate bridge_employee_project
INSERT INTO bridge_employee_project (bridge_key, project_key, employee_key, role_in_project, allocation_pct)
SELECT
    ROW_NUMBER() OVER (ORDER BY p.project_key, e.employee_key) AS bridge_key,
    p.project_key,
    e.employee_key,
    'Project Manager' AS role_in_project,
    100.0 AS allocation_pct
FROM dim_project p
INNER JOIN dim_employee e
    ON p.project_manager_id = e.employee_id
   AND e.is_current = TRUE;

-- 6. Populate fact_transactions using closed-open [valid_from, valid_to) SCD2 join
INSERT INTO fact_transactions (
    transaction_key, transaction_id, project_key, employee_key, vendor_key,
    date_key, amount, currency, amount_aed, category, payment_status,
    invoice_ref, is_approved, transaction_date
)
SELECT
    ROW_NUMBER() OVER (ORDER BY t.transaction_id) AS transaction_key,
    t.transaction_id,
    p.project_key,
    COALESCE(e.employee_key, 0) AS employee_key,
    v.vendor_key,
    d.date_key,
    COALESCE(TRY_CAST(t.amount AS DECIMAL(16,2)), 0.0) AS amount,
    COALESCE(t.currency, 'AED') AS currency,
    COALESCE(TRY_CAST(t.amount AS DECIMAL(16,2)), 0.0) AS amount_aed,
    COALESCE(t.category, 'General') AS category,
    COALESCE(t.payment_status, 'Pending') AS payment_status,
    t.invoice_ref,
    CASE WHEN t.approved_by IS NOT NULL AND TRIM(t.approved_by) NOT IN ('', 'None', 'nan') THEN TRUE ELSE FALSE END AS is_approved,
    TRY_CAST(t.transaction_date AS DATE) AS transaction_date
FROM read_json_auto('datasets/transactions.json') t
INNER JOIN dim_project p
    ON t.project_id = p.project_id
INNER JOIN dim_vendor v
    ON t.vendor_id = v.vendor_id
INNER JOIN dim_date d
    ON TRY_CAST(t.transaction_date AS DATE) = d.full_date
LEFT JOIN dim_employee e
    ON t.approved_by = e.employee_id
   AND TRY_CAST(t.transaction_date AS DATE) >= e.valid_from
   AND TRY_CAST(t.transaction_date AS DATE) < e.valid_to;


-- ===========================================================================
-- SECTION 3 — SCD Type 2 Validation Queries (Task 1.2 Verification)
-- ===========================================================================

-- Q1: No employee has more than one current record (must return zero rows)
SELECT employee_id, COUNT(*) AS current_count
FROM dim_employee
WHERE is_current = TRUE
GROUP BY employee_id
HAVING COUNT(*) > 1;

-- Q2: Show employees with version history (expect 2–5 versions)
SELECT employee_id, COUNT(*) AS version_count, MIN(valid_from) AS first_start, MAX(valid_to) AS latest_end
FROM dim_employee
WHERE employee_id != 'UNASSIGNED'
GROUP BY employee_id
ORDER BY version_count DESC
LIMIT 10;

-- Q3: Self-join to detect overlapping SCD2 periods per employee (must return zero rows)
SELECT
    a.employee_id,
    a.employee_key AS ver_1_key,
    b.employee_key AS ver_2_key,
    a.valid_from   AS ver_1_from,
    a.valid_to     AS ver_1_to,
    b.valid_from   AS ver_2_from,
    b.valid_to     AS ver_2_to
FROM dim_employee a
INNER JOIN dim_employee b
    ON a.employee_id = b.employee_id
   AND a.employee_key < b.employee_key
WHERE a.valid_from < b.valid_to
  AND a.valid_to > b.valid_from;
