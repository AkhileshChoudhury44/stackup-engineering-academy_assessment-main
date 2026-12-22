# Presight Enterprise Data Governance Framework
**Document Version:** 2.0.0  
**Author:** Akhilesh  
**Scope:** Presight Project Management & Financial Analytics Platform  
**Compliance Mandates:** UAE Federal Decree Law No. 45/2021 (UAE PDPL), EU GDPR (Regulation EU 2016/679), UAE Federal Decree Law No. 33/2021 (UAE Labor Law), ISO/IEC 27001  

---

## Executive Summary
This Data Governance Document establishes mandatory data governance policies, classification schemas, operational accountabilities, role-based access controls, and retention protocols for all datasets powering the Presight Data Warehouse: `projects.csv`, `employees.csv`, `transactions.json`, `employees_salary_history.csv`, and telemetry streams.

---

## Section 1 — Data Inventory

| Dataset | Source System | Format | Update Frequency | Volume Estimate | Daily Growth | Business Purpose |
|:---|:---|:---|:---|:---|:---|:---|
| **projects** | Jira / Oracle Primavera | CSV | Daily batch snapshot | 500 records | ~2–5 new or updated records | Core project tracking, timelines, budgets, and operational risk |
| **employees** | Workday / SAP SuccessFactors | CSV | Daily SCD2 snapshot | 1,000 records | ~1–3 staff updates | Current employee master, department mapping, and HR management |
| **transactions** | SAP Financials / Coupa | JSON | Hourly micro-batch | 50,000 records | ~500–1,000 txns/day | Financial expenditure, procurement invoices, and budget drawdown |
| **employees_salary_history** | SAP Payroll / HR Core | CSV | Monthly append batch | 1,826 records | ~20 historical revisions | Historical salary revisions, grade progression, and statutory audit trail |

---

## Section 2 — Data Classification

Data assets are classified into four confidentiality tiers:
- **Public:** Non-sensitive, shareable externally without legal or commercial risk.
- **Internal:** Internal business operations; disclosure outside Presight is unauthorized.
- **Confidential:** Sensitive commercial, operational, or financial data; restricted access.
- **Personal (PII):** Identifiable personal data governed by data protection laws.

### Comprehensive 45-Column Classification Matrix

| # | Dataset | Column Name | Data Type | Classification | PII? | Applicable Regulation | Security & Handling Rule |
|:--|:---|:---|:---|:---|:---:|:---|:---|
| 1 | `projects` | `project_id` | VARCHAR | **Internal** | No | N/A | Natural primary key; unmasked |
| 2 | `projects` | `project_name` | VARCHAR | **Internal** | No | N/A | Operational deliverable title |
| 3 | `projects` | `department` | VARCHAR | **Internal** | No | N/A | Internal organisational taxonomy |
| 4 | `projects` | `status` | VARCHAR | **Internal** | No | N/A | Operational state (In Progress, Closed, etc.) |
| 5 | `projects` | `start_date` | DATE | **Internal** | No | N/A | Scheduled project kick-off milestone |
| 6 | `projects` | `end_date` | DATE | **Internal** | No | N/A | Scheduled or actual delivery completion date |
| 7 | `projects` | `budget` | NUMERIC | **Confidential** | No | Financial / Commercial Confidential | Commercial project allocation; restricted |
| 8 | `projects` | `actual_cost` | NUMERIC | **Confidential** | No | Financial / Commercial Confidential | Realized spend; restricted to Finance/Exec |
| 9 | `projects` | `project_manager_id` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | FK referencing employee; pseudonymised |
| 10 | `projects` | `priority` | VARCHAR | **Internal** | No | N/A | Operational urgency classification |
| 11 | `projects` | `region` | VARCHAR | **Internal** | No | N/A | Regional jurisdiction (Abu Dhabi, Dubai, etc.) |
| 12 | `employees` | `employee_id` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Pseudonymised staff primary key |
| 13 | `employees` | `full_name` | VARCHAR | **Personal (PII)** | Direct | **UAE PDPL Art. 5 & GDPR Art. 4(1)** | Direct personal identity; masked for non-HR |
| 14 | `employees` | `email` | VARCHAR | **Personal (PII)** | Direct | **UAE PDPL Art. 5 & GDPR Art. 4(1)** | Direct contact identifier; AES-256 encrypted |
| 15 | `employees` | `department` | VARCHAR | **Internal** | No | N/A | Org unit alignment |
| 16 | `employees` | `role` | VARCHAR | **Internal** | No | N/A | Job title designation |
| 17 | `employees` | `level` | VARCHAR | **Internal** | No | N/A | Seniority grade hierarchy |
| 18 | `employees` | `hire_date` | DATE | **Personal (PII)** | Indirect | **UAE PDPL Art. 5 & UAE Labor Law** | Employment milestone; indirect identifiability |
| 19 | `employees` | `salary` | NUMERIC | **Confidential** | Indirect | **UAE PDPL Art. 5 & UAE Labor Law** | Highly confidential; strict HR/Exec RBAC |
| 20 | `employees` | `manager_id` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Reporting line hierarchy |
| 21 | `employees` | `region` | VARCHAR | **Internal** | No | N/A | Office duty post |
| 22 | `employees` | `status` | VARCHAR | **Internal** | No | N/A | Active / On Leave / Terminated status |
| 23 | `employees` | `years_experience` | INTEGER | **Internal** | No | N/A | Prior professional tenure |
| 24 | `employees_salary_history` | `employee_id` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Natural staff reference; pseudonymised |
| 25 | `employees_salary_history` | `previous_salary` | NUMERIC | **Confidential** | Indirect | **UAE PDPL Art. 5 & UAE Labor Law** | Baseline historical compensation; NULL on initial Hire rows |
| 26 | `employees_salary_history` | `new_salary` | NUMERIC | **Confidential** | Indirect | **UAE PDPL Art. 5 & UAE Labor Law** | Revised compensation amount |
| 27 | `employees_salary_history` | `previous_role` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Role before the change; NULL on Hire rows |
| 28 | `employees_salary_history` | `new_role` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Role after the change |
| 29 | `employees_salary_history` | `previous_level` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Grade before the change; NULL on Hire rows |
| 30 | `employees_salary_history` | `new_level` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Grade after the change |
| 31 | `employees_salary_history` | `effective_date` | DATE | **Personal (PII)** | Indirect | **UAE PDPL Art. 5 & UAE Labor Law** | Date the compensation change took effect |
| 32 | `employees_salary_history` | `change_type` | VARCHAR | **Confidential** | Indirect | UAE PDPL Art. 5 | Hire / Promotion / Adjustment; discloses performance outcomes |
| 33 | `employees_salary_history` | `change_reason` | VARCHAR | **Confidential** | Indirect | UAE PDPL Art. 5 | Free-text reason; may reveal performance information |
| 34 | `transactions` | `transaction_id` | VARCHAR | **Internal** | No | N/A | Financial ledger transaction primary key |
| 35 | `transactions` | `project_id` | VARCHAR | **Internal** | No | N/A | Foreign key to `projects.csv` |
| 36 | `transactions` | `vendor_id` | VARCHAR | **Internal** | No | N/A | Unique vendor supplier identifier |
| 37 | `transactions` | `vendor_name` | VARCHAR | **Confidential** | No | Commercial Confidential | Vendor commercial supplier entity name |
| 38 | `transactions` | `amount` | NUMERIC | **Confidential** | No | Commercial / Financial Confidential | Transaction monetary quantum |
| 39 | `transactions` | `currency` | VARCHAR | **Internal** | No | N/A | Currency denominator (AED) |
| 40 | `transactions` | `notes` | VARCHAR | **Internal** | No | N/A | Free-text memo; may contain incidental names, so review before sharing externally |
| 41 | `transactions` | `category` | VARCHAR | **Internal** | No | N/A | Spend classification category |
| 42 | `transactions` | `payment_status` | VARCHAR | **Internal** | No | N/A | Settlement state (Paid, Pending, etc.) |
| 43 | `transactions` | `transaction_date` | DATE | **Internal** | No | N/A | Accounting posting date |
| 44 | `transactions` | `invoice_ref` | VARCHAR | **Confidential** | No | Commercial Confidential | Commercial tax invoice voucher code |
| 45 | `transactions` | `approved_by` | VARCHAR | **Internal** | Indirect | UAE PDPL Art. 5 | Authorising manager employee ID |

---

## Section 3 — Data Ownership

| Dataset | Data Owner (role) | Data Steward (role) | Access Approver |
|:---|:---|:---|:---|
| **projects** | Head of PMO / VP of Engineering | Lead PMO Data Steward | VP of Engineering |
| **employees** | Chief Human Resources Officer (CHRO) | HR Analytics Manager | HR Operations Lead |
| **transactions** | Chief Financial Officer (CFO) | Financial Controller / Finance Ops Lead | Head of Commercial Finance |
| **employees_salary_history** | Chief Human Resources Officer (CHRO) & CFO | Compensation & Benefits Specialist | CHRO & Legal Counsel (Dual Sign-off) |

### Explanation: Data Owner vs. Data Steward

- **Data Owner (Accountability):** The Data Owner is a senior executive or business unit leader with formal accountability for a specific business domain. The Data Owner determines the business definition of data, authorizes who can access it, defines classification levels, approves retention/deletion policies, and accepts residual regulatory and compliance risks.
- **Data Steward (Responsibility):** The Data Steward is an operational and analytical specialist designated by the Data Owner. The Steward is responsible for day-to-day data quality, metadata cataloging, enforcing validation rules, triaging data quality alerts, ensuring pipeline transformations preserve business semantics, and verifying schema changes before production rollout.
- *Summary:* **The Owner is accountable for policy and access; the Steward is responsible for operational implementation and hygiene.**

---

## Section 4 — Retention Policy

| Dataset | Retention Period | Justification (Business Need & Regulatory) | Disposal Method | Enforcing Authority |
|:---|:---|:---|:---|:---|
| **projects** | 5 years post project completion | Business: historical project ROI benchmarking, warranty analysis. Regulatory: commercial contract statute of limitations. | Soft deletion from analytics, archival to cold object storage (WORM) | VP of Engineering & Archival Automation |
| **employees** | Employment duration + 5 years | Business: re-hire checks, reference verification. Regulatory: UAE Federal Decree Law No. 33/2021 (Labor Law) Art. 54. | Cryptographic erasure of PII (`full_name`, `email`), pseudonymisation of IDs | CHRO & Legal Compliance Officer |
| **transactions** | 7 years from transaction date | Business: vendor audit, internal financial planning. Regulatory: UAE Federal Law on Commercial Companies & Corporate Tax Law (statutory 7-year audit requirement). | Immutable archival tier; permanent cryptographic shredding after 7th fiscal year | CFO & Internal Audit |
| **employees_salary_history** | **10 years** post employment termination | Business: pension calculation, retroactive compensation audits. Regulatory: UAE Labor Law (end-of-service gratuity and wage claims) and tax-audit rules require compensation records to be kept well beyond the typical employee-file period. **10 years is Presight's conservative policy** (covers the 7-year financial-record period plus labour-claim limitation windows); Legal must confirm the exact statutory figure. | Cold storage retention with AES-256 encryption; automated permanent shredding after 10-year maturity | Joint CHRO, CFO & Data Protection Officer (DPO) |

### Special Consideration: `employees_salary_history.csv`
`employees_salary_history.csv` contains chronological compensation changes, promotions, and base salary adjustments. Under UAE Federal Decree Law No. 33/2021 (UAE Labor Law) regarding End-of-Service Gratuity (ESG) calculations and statutory commercial claims, Presight retains compensation records for **10 years** post-separation as a conservative policy (to be confirmed by Legal against the current statutory period). This extended duration ensures that any legal disputes concerning gratuity settlements, severance claims, or retrospective tax compliance can be verified against immutable historical audit logs. Access during this 10-year archival window is restricted to CHRO-authorized compliance personnel.

---

## Section 5 — Access Control & RBAC Matrix

| Persona | Projects | Employees | Transactions | Salary History |
|:---|:---:|:---:|:---:|:---:|
| **Data Engineer** | Full (including delete) | Read + Write | Full (including delete) | **None** |
| **BI Analyst** | Read | Read (PII Masked) | Read (Aggregated) | **None** |
| **Finance Team** | Read | Read (PII masked, no salary) | Full (including delete) | **None** |
| **HR Team** | None | Full (including delete) | None | **Read + Write** |
| **Executive** | Read | Read (PII masked) | Read | **None** (aggregated compensation reports via HR only) |

*Access levels: `None`, `Read`, `Read + Write`, `Full (including delete)`*

### Access Control Rationale & Least Privilege Justification
1. **Salary History Isolation:** Historical salary progression is highly sensitive commercial and personal information. Accidental exposure leads to employee discord, market poaching, and regulatory breach under UAE PDPL. Therefore, Data Engineers, BI Analysts, and general Finance Team members have strictly **None** access.
2. **Data Engineer Access:** Data Engineers possess operational write access to build and maintain pipelines for Projects and Transactions. However, sensitive salary history tables are managed via automated parameterised migrations with zero engineer read/write access to production rows.
3. **BI Analyst Access:** Analysts require project and transactional visibility to calculate KPIs, but view pseudonymised employees (PII masked) and aggregated transaction spend to protect commercial terms.
4. **Finance Team Access:** Full access to `transactions` for reconciliation and budgeting; Read access to `projects` to monitor cost variance; zero access to employee salary details.
5. **HR Team Access:** Exclusive custodians of `employees` and `employees_salary_history`. They require Read + Write for onboarding, promotion tracking, and severance processing.
6. **Executive Access:** Read-only visibility on projects, transactions and masked employee data. Individual salary history is not exposed; executives receive aggregated compensation reports prepared by HR, which keeps the least-privilege principle intact.

---

## Section 6 — End-to-End Data Lineage

```mermaid
flowchart TD
    subgraph OperationalSources["1. Operational Source Systems"]
        S1["Oracle / Jira PMO<br/>(projects.csv)"]
        S2["Workday HRIS<br/>(employees.csv)"]
        S3["SAP Payroll<br/>(employees_salary_history.csv)"]
        S4["SAP Financials / Coupa<br/>(transactions.json)"]
        S5["Kafka Event Stream<br/>(events_stream/*.jsonl)"]
    end

    subgraph LandingZone["2. Raw Landing Zone (Immutable Storage)"]
        R1["datasets/projects.csv<br/>(500 records)"]
        R2["datasets/employees.csv<br/>(1,000 records)"]
        R3["datasets/employees_salary_history.csv<br/>(1,826 records)"]
        R4["datasets/transactions.json<br/>(50,000 records)"]
        R5["datasets/events_stream/*.jsonl<br/>(100,000 events)"]
    end

    subgraph DQGate["3. Automated Quality Gate (Task 4.3 DQ Framework, `4.2_dq_framework.py`)"]
        DQ1["projects quality checks<br/>(Completeness, PK, Dates, Ranges)"]
        DQ2["employees quality checks<br/>(Completeness, PK, Salary Ranges, Values)"]
        DQ3["transactions quality checks<br/>(Completeness, PK, Foreign Keys, Amounts)"]
        DQ4["salary history quality checks<br/>(Completeness, Salary Bounds, FKs)"]
    end

    subgraph TransformationLayer["4. ETL Transformation & Cleaning Layer (Task 2.2 / 1.1&1.3_etl_pipeline.py & 2.1_etl_full.py)"]
        T1["Clean Projects<br/>- Impute null budgets<br/>- Calculate budget_variance<br/>- Map status_category"]
        T2["Clean Employees<br/>- Synthesize missing emails<br/>- Median hire date imputation<br/>- Fix negative experience<br/>- Cap salary outliers"]
        T3["Enrich Transactions<br/>- Flatten JSON<br/>- Join project & approver context<br/>- Derive is_approved & amount_aed"]
    end

    subgraph WarehouseServing["5. Warehouse & Analytical Storage"]
        W1["outputs/projects_clean.csv"]
        W2["outputs/employees_clean.csv"]
        W3["outputs/transactions_clean.csv"]
        W4["PostgreSQL presight_warehouse<br/>(Star Schema: dim_project, dim_employee, fact_transactions)"]
    end

    subgraph ReportingLayer["6. Analytics & Downstream Serving"]
        BI["Executive Power BI Dashboards<br/>(Task 2.4)"]
        SQL["Analytical Queries Q1–Q6<br/>(Task 2.1 & 2.3)"]
        AUD["Data Governance & Compliance Audit Logs"]
    end

    S1 --> R1
    S2 --> R2
    S3 --> R3
    S4 --> R4
    S5 --> R5

    R1 --> DQ1
    R2 --> DQ2
    R3 --> DQ4
    R4 --> DQ3

    DQ1 --> T1
    DQ2 --> T2
    DQ3 --> T3
    DQ4 --> T2

    T1 --> W1
    T2 --> W2
    T3 --> W3

    W1 & W2 & W3 --> W4

    W4 --> BI
    W4 --> SQL
    W4 --> AUD
```

### ASCII Lineage Flow Diagram

```
Operational Sources        Raw Files (Landing)           Quality Gate (Task 4.3)       Clean / Enriched (outputs/)    Warehouse & Reports
───────────────────        ───────────────────           ───────────────────────       ───────────────────────────    ───────────────────
[ Jira / Primavera ]  ──>  [ datasets/projects.csv ]  ──> [ DQ: 90% nulls, PK, Dates]  ──> [ projects_clean.csv ]     ──> [ dim_project ]
[ Workday HRIS     ]  ──>  [ datasets/employees.csv ] ──> [ DQ: PK, Salary, Status  ]  ──> [ employees_clean.csv ]    ──> [ dim_employee ]
[ SAP Financials   ]  ──>  [ datasets/transactions ]  ──> [ DQ: PK, Amount, FKs     ]  ──> [ transactions_clean.csv ] ──> [ fact_transactions ]
[ SAP Payroll      ]  ──>  [ datasets/salary_hist  ]  ──> [ DQ: Salary bounds, FK   ]  ──> [ WORM Cold Storage   ]    ──> [ ESG Audit Log ]
                                                                                                                           │
                                                                                                                           ▼
                                                                                                                   [ PostgreSQL Star Schema ]
                                                                                                                           │
                                                                                                                   [ Power BI & SQL Q1-Q6 ]
```
