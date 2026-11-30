SELECT
    product_id,
    product_name,
    stock_quantity
FROM {{ ref('stg_products') }}
WHERE stock_quantity < 0