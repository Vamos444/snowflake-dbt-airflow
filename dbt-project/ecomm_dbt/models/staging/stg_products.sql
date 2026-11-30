SELECT
    product_id,
    product_name,
    category,
    unit_price,
    stock_quantity,
    is_active
FROM {{ ref('products') }}