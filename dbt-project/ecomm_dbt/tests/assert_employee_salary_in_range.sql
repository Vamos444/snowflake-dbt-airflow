SELECT
    employee_id,
    employee_name,
    salary
FROM {{ ref('stg_employees') }}
WHERE salary < 30000
   OR salary > 500000