-- Returns rows where unit_price is zero or negative — test fails if any row returned
SELECT
    product_id,
    product_name,
    unit_price
FROM {{ ref('stg_products') }}
WHERE unit_price <= 0