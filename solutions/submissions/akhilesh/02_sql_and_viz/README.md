# Pillar 2: SQL and Data Visualisation

**Candidate:** Akhilesh  
**Assessment:** StackUp Engineering Academy — Data Engineering Assessment

---

## Deliverables in this Directory

This directory contains the full-scale transaction ETL, analytical SQL queries, query optimisation analysis, and business intelligence dashboard for Pillar 2:

1. **`2.1_etl_full.py`**: High-performance vectorized ETL pipeline processing 50,000 transaction records, dimensional enrichment, and audit generation in 1–5 seconds (limit 30 s).
2. **`2.2_queries.sql`**: PostgreSQL script answering all 6 core business questions (Task 2.1) against the star schema built by `01_Foundations/1.2_data_model.sql`, with the exact thresholds, SCD2 handling and zero-division guards.
3. **`2.3_Explain.sql`**: Production query optimisation analysis with `EXPLAIN ANALYZE` bottleneck breakdowns, CTE scalar isolation, duplicate removal (`is_current = TRUE`), and index recommendations.
4. **`2.4_Dashboard.pbix`**: Power BI dashboard (specification in `2.4_Dashboard.md` and `2.4_dashboard_design.md`).
5. **`README.md`**: Execution guide and architecture documentation.

---

## 1. Input Datasets

The ETL and SQL scripts read directly from the assessment `datasets/` directory:
- `datasets/projects.csv` (500 projects)
- `datasets/employees.csv` (1,000 employees)
- `datasets/employees_salary_history.csv` (1,826 historical compensation records)
- `datasets/transactions.json` (50,000 financial transactions)

---

## 2. Full-Scale Transaction ETL (`2.1_etl_full.py`)

### Execution
From the assessment repository root, execute:
```bash
python "solutions/submissions/akhilesh/02_sql_and_viz/2.1_etl_full.py"
```

### Key Engineering Decisions & Audit Rules
- **Vectorized Parsing:** Ingests 50,000 JSON records using `pd.json_normalize` with vectorized processing completing in about 1s (SLA limit: 30s).
- **Amount Imputation:** Missing or invalid financial amounts are defaulted to `0.0` in `amount_aed` to prevent NaN propagation across aggregate calculations.
- **Approver Handling:** Unassigned or missing approver IDs are preserved as `is_approved = False` and labeled as `"Unassigned / Pending"`.
- **Dimensional Enrichment:** Left joins against the cleaned projects (`project_id`, `project_name`, `department`) and employees (`approver_full_name`), with validation ensuring transaction cardinality is strictly preserved at 50,000 rows.
- **Output:** Writes all three cleaned datasets (`projects_clean.csv`, `employees_clean.csv`, `transactions_clean.csv`) and `pipeline_summary.txt` (with before/after row counts, DQ decisions, and execution times) to `outputs/results/Akhilesh/02_sql_and_viz/` and mirrors them directly to `outputs/`.

---

## 3. Core Business Queries (`2.2_queries.sql`)

### Execution
> **PostgreSQL prerequisites** (once): `docker compose up -d postgres` (service `presight-postgres`, `localhost:5432`, user `presight`, password `presight123`) and `pip install psycopg2-binary`. The loader creates the `presight_warehouse` database itself. Override the connection with the standard `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` variables.

Run from the repository root (after `1.2_load_warehouse.py`):
```bash
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.2_queries.sql
```


### Questions Addressed
1. **Q1 — Department Budget Performance:** Identifies departments spending > 90% of budget or over budget using `HAVING` and zero-division protection.
2. **Q2 — Project Manager Workload:** Managers with more than 3 active projects, joined to `dim_employee` on `is_current = TRUE` and grouped by `employee_id` (names are not unique). On this data the maximum is 3, so the strict query returns 0 rows; change `> 3` to `>= 3` to see the 9 managers at peak load.
3. **Q3 — Vendor Concentration Risk:** Calculates vendor spend percentage using window aggregation `100.0 * sum(amount) / sum(sum(amount)) OVER ()`, flagging vendors above 5% (`MEDIUM`) and 10% (`HIGH`). The largest vendor holds 4.36%, so the strict query returns 0 rows; remove the `WHERE` filter to rank all vendors.
4. **Q4 — Projects with Open Financial Issues:** Identifies projects with `'Pending'` or `'Disputed'` transaction totals exceeding 50,000 AED.
5. **Q5 — Monthly Spend Trends:** Calculates monthly category spend, cumulative running totals via `SUM() OVER (PARTITION BY category ORDER BY year_month)`, and month-over-month % change via `LAG()`.
6. **Q6 — Employee Salary Progression:** Evaluates SCD Type 2 employee history to identify the top 20 single salary increases in AED by self-joining each version's `valid_to` to the next version's `valid_from`.

---

## 4. Query Optimisation & Explain Plan (`2.3_Explain.sql`)

### Execution
> **Prerequisite:** Ensure `2.2_queries.sql` has been executed once to populate the star schema tables.

Run from the repository root (prints the row count and first rows of every statement; use `psql` for the full `EXPLAIN` text):
```bash
python "solutions/submissions/akhilesh/02_sql_and_viz/run_sql.py" 2.3_Explain.sql
```


### Bottleneck Analysis (`EXPLAIN (ANALYZE, BUFFERS)` on PostgreSQL 15)
The real plans are pasted in `2.3_Explain.sql`. The baseline query suffered from:
1. **SCD2 duplication (correctness):** joining `dim_employee` without `is_current = TRUE` matches every historical version of a manager, turning 2,127 correct rows into 4,806.
2. **Two sequential scans of `fact_transactions`:** one for the `avg(amount)` subquery (an uncorrelated InitPlan, so evaluated once, not per row) and one for the join, each reading all 50,000 rows to keep the 8,927 `Pending` ones.
3. **Full scan of `dim_employee`** to build the hash although only 1,000 of 2,234 rows are current.

### Optimisation Strategy
1. **Explicit joins + `e.is_current = TRUE`:** exactly one manager row per project (2,127 rows, correct).
2. **Partial covering index** `idx_fact_pending_covering ON fact_transactions (project_key) INCLUDE (amount) WHERE payment_status = 'Pending'`: both scans become `Index Only Scan` with `Heap Fetches: 0`.
3. **Partial index** `idx_employee_current ON dim_employee (employee_id) WHERE is_current`.
4. **Pre-aggregation (step 4e):** a materialized view `mv_pending_avg` stores the Pending average, and `idx_fact_pending_amount ON fact_transactions (amount) INCLUDE (project_key) WHERE payment_status = 'Pending'` turns `amount > avg` into an index range scan that reads only the 2,127 qualifying rows.
5. **A CTE version was tested and rejected:** PostgreSQL 15 materialises a CTE referenced twice, so it was not faster than the plain form.

### Measured results (median of 40 runs, warm cache)
| Variant | Time | Rows |
|:---|---:|---:|
| Original, no secondary indexes | 14.9 ms | 4,806 (wrong) |
| Original + indexes | 5.9 ms | 4,806 (wrong) |
| Rewritten + two indexes, live average | 5.0 ms | 2,127 |
| Rewritten + indexes + materialized average (final) | **1.03 ms** | **2,127** |

That is about **14x faster** (about 10x counting planning time) with 2,679 wrong rows removed. Indexes and the `is_current` fix alone give about 3x; the materialized average is what passes 10x. **Trade-off:** the stored average is a snapshot, so run `REFRESH MATERIALIZED VIEW mv_pending_avg;` after each load that changes Pending transactions, or results use the old average. A 1,000,000-row test of the design without step 4e gave only 1.6x, so the larger gain comes from pre-aggregation, not from indexes alone.

---

## 5. Power BI Dashboard (`2.4_Dashboard.pbix`)

The interactive Power BI dashboard connects to the cleaned star schema to provide executive visibility across:
- **KPI cards:** total budget, total actual, over-budget share, transaction count.
- **Department bar chart:** budget vs actual cost (Q1).
- **Monthly line chart:** spend by category (Q5).
- **Vendor donut:** top 5 vendors by spend (Q3). It was previously split by project status; it now uses `vendor_name` with a Top-N filter.
- **Top 10 table:** projects by budget variance.
- **Slicers:** region, status, year.

The donut was edited in the report definition outside Power BI Desktop. Open the file once in Desktop and refresh to confirm it renders.
