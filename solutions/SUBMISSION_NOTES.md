# Submission Notes — Akhilesh

Summary, assumptions and decisions for the StackUp Data Engineering assessment. Execution steps are in [`RUN_INSTRUCTIONS.md`](../RUN_INSTRUCTIONS.md); each pillar folder under `submissions/akhilesh/` has its own README.

**Stack:** Python 3.11, pandas, PostgreSQL 15, PySpark, Kafka, Airflow, Docker.

---

## 1. Summary

| Pillar | Result |
| :--- | :--- |
| 1 Foundations | Projects cleaned (500 rows, 17 columns). Employees audited: 10 missing emails, 8 sentinel hire dates, 5 negative experience values, 1 self-managed row and 3 out-of-band salaries, each flagged with a `dq_*` column. PostgreSQL star schema with an SCD2 employee dimension (2,233 versions for 1,000 employees, one current row each, no overlaps). |
| 2 SQL & viz | Six queries run on PostgreSQL. 50,000-transaction ETL in 1–5 s (limit 30 s). Query 2.3 went from 14.9 ms to 1.03 ms (about 14x) and from 4,806 wrong rows to 2,127 correct ones. Power BI dashboard with real KPIs. |
| 3 Big data | Spark: 100,000 events to five Parquet tables in about 105 s. Kafka: verified against a live broker with 1,000 messages and 2 Critical escalations forwarded. Airflow DAG with a data-quality gate runs end to end in standalone mode. |
| 4 Infrastructure | Multi-stage, non-root Docker image (441 MB) that runs the ETL in 1–5 s. Configurable DQ framework. Governance document covering all 45 columns. |

---

## 2. Assumptions

* All 50,000 transactions are in AED (checked), so `amount_aed = amount`. A null amount becomes 0.0.
* A null `approved_by` means the transaction is unapproved. It is kept, with `is_approved = FALSE` and the approver shown as "Unassigned / Pending", so no spend is lost. In the warehouse these rows point to a sentinel employee (`employee_key = 0`).
* Salary bands per level (Junior 8k–25k, Mid 14k–32k, Senior 22k–45k, Lead 32k–60k, Director 45k–90k AED) are my own assumption, chosen from the observed distribution. They drive the outlier fix and the DQ check.
* `projects.actual_cost` and the transaction amounts come from different ledgers and are not expected to reconcile. KPI cards use project figures; vendor and category visuals use transaction figures.
* The 10-year retention for salary history is a conservative company policy, not a quoted statute. Legal should confirm the exact UAE period.

## 3. Key decisions

* **PostgreSQL only.** One engine for the schema, queries and benchmark, so `EXPLAIN (ANALYZE, BUFFERS)` shows real index scans. A small Python loader `COPY`s staging tables and the schema is built in SQL.
* **SCD2 join.** Facts join the employee version in force on the transaction date (closed-open interval). An approval dated before an employee's first recorded version uses that first version rather than the sentinel.
* **Fixes, not deletes.** Bad employee values are repaired (median, absolute value, root manager) and flagged, so nothing is silently dropped.
* **Query 2.3.** The correctness fix (`is_current`) matters most. Indexes alone give about 3x; the rest comes from a materialized view holding the pending average plus an index ordered by `amount`. The trade-off is that the view must be refreshed after loads.
* **Honest fallbacks.** The Kafka script records `live_kafka` or `offline_fallback` in its summary, reports measured throughput, and logs the real error if the client cannot be imported.
* **Single source for DQ rules.** The Airflow DAG and the ETL both call the same `run_data_quality_checks()` and `DQ_CONFIG`.

## 4. Known limits

* Q2 (managers with more than 3 active projects) and Q3 (vendors above 5% of spend) return 0 rows because the data never crosses those thresholds. The strict thresholds from the brief are kept.
* The dashboard donut shows the top 5 vendors but no "Other" slice, which needs a manual group in Power BI Desktop.
* The 14x in Task 2.3 depends on the materialized average. Without it the figure is about 3x.
* Airflow was verified in standalone mode; the Docker Airflow cluster was not exercised in this review.
