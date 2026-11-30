SELECT
    employee_id,
    employee_name,
    department,
    salary,
    manager_id,
    status
FROM {{ ref('employees') }}
