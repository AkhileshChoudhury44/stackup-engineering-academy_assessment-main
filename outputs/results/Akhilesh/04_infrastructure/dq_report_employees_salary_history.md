# Data Quality Report

Checks run: 8
Checks passed: 4
Checks failed: 4

Each row below explains what was tested, the measured value, the expected rule, and whether the row-level check passed.

| check | dataset | passed | failed_rows | details | metric_name | metric_value | expected |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| completeness | employees_salary_history | True | 0 | Measures how much of the table is populated across all cells. | completeness | 90.24% | At least 85.00% populated |
| primary_key:employee_id | employees_salary_history | False | 1826 | Checks that the business key is present once per row. | null_or_duplicate_rows_in_employee_id | 1826 | Zero nulls and zero duplicates |
| primary_key:effective_date | employees_salary_history | False | 907 | Checks that the business key is present once per row. | null_or_duplicate_rows_in_effective_date | 907 | Zero nulls and zero duplicates |
| primary_key:change_type | employees_salary_history | False | 1826 | Checks that the business key is present once per row. | null_or_duplicate_rows_in_change_type | 1826 | Zero nulls and zero duplicates |
| numeric_range:previous_salary | employees_salary_history | False | 594 | Checks whether numeric values fall inside the expected business range. | previous_salary | 0..100000 | Values between 0 and 100000 |
| numeric_range:new_salary | employees_salary_history | True | 0 | Checks whether numeric values fall inside the expected business range. | new_salary | 0..100000 | Values between 0 and 100000 |
| valid_date:effective_date | employees_salary_history | True | 0 | Checks whether the date can be parsed correctly. | effective_date | 1826 valid / 0 invalid | Valid date values |
| foreign_key:employee_id | employees_salary_history | True | 0 | Checks whether the reference key exists in the related table. | employee_id | 0 missing rows | Match values in employees.employee_id |
