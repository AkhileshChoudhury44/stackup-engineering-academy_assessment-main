-- =============================================================
-- StackUp Engineering Academy — Data Engineering Assessment
-- Pillar 2: SQL & Data Visualization — Task 2.1: Six Business Queries
-- Trainee: Akhilesh
-- Database Target: PostgreSQL 15
--
-- PREREQUISITE:
--   Run Pillar 1 Task 1.2 first to build and populate the 6-table Star Schema:
--     python solutions/submissions/akhilesh/01_Foundations/1.2_load_warehouse.py
--
-- HOW TO RUN:
--   python solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py 2.2_queries.sql
--   or: docker exec -i presight-postgres psql -U presight -d presight_warehouse < solutions/submissions/akhilesh/02_sql_and_viz/2.2_queries.sql
-- =============================================================


-- ---------------------------------------------------------------------------
-- Q1: Which departments have spent more than 90% of their total allocated budget?
-- Include departments that are over budget.
--
-- Approach:
--   Aggregate budget and actual_cost at department granularity from dim_project,
--   guard against zero division with NULLIF, and retain departments where
--   spend_percentage > 90% OR actual spend exceeds budget.
-- ---------------------------------------------------------------------------
SELECT
    department,
    round(sum(budget), 2) AS total_budget,
    round(sum(actual_cost), 2) AS total_actual_cost,
    round(100.0 * sum(actual_cost) / nullif(sum(budget), 0), 2) AS spend_percentage,
    sum(actual_cost) > sum(budget) AS over_budget
FROM dim_project
GROUP BY department
HAVING (100.0 * sum(actual_cost) / nullif(sum(budget), 0) > 90.0)
    OR sum(actual_cost) > sum(budget)
ORDER BY spend_percentage DESC;


-- ---------------------------------------------------------------------------
-- Q2: Which managers are currently overseeing more than three active projects?
-- Filter on is_current = TRUE to capture current employee identity.
--
-- DATASET AUDIT NOTE:
--   In projects.csv (500 projects), active ('In Progress') projects are distributed
--   such that the maximum count assigned to any single manager is 3 (9 managers have 3;
--   0 managers have > 3). Strict '> 3' returns 0 rows on this dataset; change '> 3'
--   to '>= 3' to inspect the 9 managers at peak active workload.
-- ---------------------------------------------------------------------------
SELECT
    e.full_name,
    e.email,
    count(p.project_key) AS active_project_count,
    round(sum(p.budget), 2) AS combined_budget_responsibility,
    round(sum(p.actual_cost), 2) AS combined_actual_spend
FROM dim_project p
JOIN dim_employee e
  ON e.employee_id = p.project_manager_id
 AND e.is_current = TRUE
WHERE p.status_category = 'Active'   -- 'In Progress' maps to 'Active' in Task 1.1
-- Group by the natural key: employee names are not unique (270 duplicate names in employees.csv)
GROUP BY e.employee_id, e.full_name, e.email
HAVING count(p.project_key) > 3
ORDER BY active_project_count DESC, combined_budget_responsibility DESC;


-- ---------------------------------------------------------------------------
-- Q3: Which vendors account for more than 5% of total transaction spend?
-- Concentration risk: HIGH if > 10%, MEDIUM if 5–10%, else NORMAL.
--
-- DATASET AUDIT NOTE:
--   Across 50,000 transactions the largest single vendor share is ~4.36%, so strict
--   '> 5.0' returns 0 rows on this dataset. Remove the WHERE filter and add
--   LIMIT 10 to inspect the top portfolio vendors (used in Task 2.4 Donut Chart).
-- ---------------------------------------------------------------------------
WITH vendor_spend AS (
    SELECT
        v.vendor_name,
        round(sum(f.amount_aed), 2) AS total_spend,
        count(f.transaction_key) AS transaction_count,
        round(100.0 * sum(f.amount_aed) / nullif(sum(sum(f.amount_aed)) OVER (), 0), 2) AS percentage_of_total_spend
    FROM fact_transactions f
    JOIN dim_vendor v USING (vendor_key)
    GROUP BY v.vendor_name
)
SELECT
    vendor_name,
    total_spend,
    transaction_count,
    percentage_of_total_spend,
    CASE
        WHEN percentage_of_total_spend > 10.0 THEN 'HIGH'
        WHEN percentage_of_total_spend >= 5.0 THEN 'MEDIUM'
        ELSE 'NORMAL'
    END AS risk_flag
FROM vendor_spend
WHERE percentage_of_total_spend > 5.0
ORDER BY percentage_of_total_spend DESC;


-- ---------------------------------------------------------------------------
-- Q4: Which projects have pending or disputed transactions totalling more than 50,000 AED?
--
-- Approach:
--   Filter fact_transactions to Pending/Disputed rows before joining dim_project,
--   group by project attributes, and filter HAVING sum(amount_aed) > 50,000.
-- ---------------------------------------------------------------------------
SELECT
    p.project_id,
    p.project_name,
    p.department,
    p.status AS project_status,
    count(*) AS open_transaction_count,
    round(sum(f.amount_aed), 2) AS open_transaction_value
FROM fact_transactions f
JOIN dim_project p USING (project_key)
WHERE f.payment_status IN ('Pending', 'Disputed')
GROUP BY p.project_id, p.project_name, p.department, p.status
HAVING sum(f.amount_aed) > 50000.0
ORDER BY open_transaction_value DESC;


-- ---------------------------------------------------------------------------
-- Q5: Show total transaction spend per month and category, with a running total
-- and month-over-month percentage change within each category.
--
-- Approach:
--   Aggregate fact_transactions joined to dim_date into monthly spend per
--   (year_month, category), then apply SUM() OVER (...) for cumulative spend
--   and LAG() for month-over-month percentage change.
-- ---------------------------------------------------------------------------
WITH monthly AS (
    SELECT
        to_char(d.full_date, 'YYYY-MM') AS year_month,
        f.category,
        sum(f.amount_aed) AS monthly_spend
    FROM fact_transactions f
    JOIN dim_date d ON f.date_key = d.date_key
    GROUP BY 1, 2
),
monthly_metrics AS (
    SELECT
        year_month,
        category,
        monthly_spend,
        round(sum(monthly_spend) OVER (PARTITION BY category ORDER BY year_month), 2) AS running_total,
        lag(monthly_spend) OVER (PARTITION BY category ORDER BY year_month) AS prev_month_spend
    FROM monthly
)
SELECT
    year_month,
    category,
    round(monthly_spend, 2) AS monthly_spend,
    running_total,
    round(
        CASE
            WHEN prev_month_spend IS NULL OR prev_month_spend = 0 THEN 0.0
            ELSE 100.0 * (monthly_spend - prev_month_spend) / prev_month_spend
        END, 2
    ) AS month_over_month_pct_change
FROM monthly_metrics
ORDER BY category ASC, year_month ASC;


-- ---------------------------------------------------------------------------
-- Q6: Which employees received the largest single salary increase in AED?
--
-- Approach:
--   Self-join dim_employee SCD Type 2 history matching each previous version's
--   valid_to directly to the subsequent version's valid_from under [valid_from, valid_to).
-- ---------------------------------------------------------------------------
SELECT
    curr.employee_id,
    curr.full_name,
    curr.valid_from AS change_date,
    round(prev.salary, 2) AS previous_salary,
    round(curr.salary, 2) AS new_salary,
    round(curr.salary - prev.salary, 2) AS increase_amount,
    round(((curr.salary - prev.salary) / nullif(prev.salary, 0)) * 100.0, 2) AS increase_pct
FROM dim_employee prev
INNER JOIN dim_employee curr
    ON prev.employee_id = curr.employee_id
   AND prev.valid_to = curr.valid_from
   AND prev.employee_key != curr.employee_key
WHERE curr.salary > prev.salary
  AND curr.employee_id != 'UNASSIGNED'
ORDER BY increase_amount DESC
LIMIT 20;
