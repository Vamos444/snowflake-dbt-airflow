SELECT
    e.employee_id,
    e.employee_name,
    e.manager_id
FROM {{ ref('stg_employees') }} e
WHERE e.manager_id IS NOT NULL
  AND e.manager_id NOT IN (
      SELECT employee_id FROM {{ ref('stg_employees') }}
  )
