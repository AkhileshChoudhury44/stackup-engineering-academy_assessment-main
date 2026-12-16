# Data Quality Report

Checks run: 6
Checks passed: 6
Checks failed: 0

Each row below explains what was tested, the measured value, the expected rule, and whether the row-level check passed.

| check | dataset | passed | failed_rows | details | metric_name | metric_value | expected |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| completeness | employees_salary_history | True | 0 | Measures how much of the table is populated across all cells. | completeness | 90.24% | At least 85.00% populated |
| composite_primary_key:employee_id+effective_date+change_type | employees_salary_history | True | 0 | Checks that the composite key (employee_id, effective_date, change_type) is present and unique across rows. | null_or_duplicate_rows_in_employee_id+effective_date+change_type | 0 | Zero nulls and zero duplicates across composite key |
| numeric_range:previous_salary | employees_salary_history | True | 0 | Checks whether numeric values fall inside the expected business range. | previous_salary | 0..100000 | Values between 0 and 100000 |
| numeric_range:new_salary | employees_salary_history | True | 0 | Checks whether numeric values fall inside the expected business range. | new_salary | 0..100000 | Values between 0 and 100000 |
| valid_date:effective_date | employees_salary_history | True | 0 | Checks whether dates parse cleanly and respect future-date bounds. | effective_date | 1826 valid / 0 invalid | Valid non-future date values |
| foreign_key:employee_id | employees_salary_history | True | 0 | Checks whether the reference key exists in the related table. | employee_id | 0 missing rows | Match values in employees.employee_id |
