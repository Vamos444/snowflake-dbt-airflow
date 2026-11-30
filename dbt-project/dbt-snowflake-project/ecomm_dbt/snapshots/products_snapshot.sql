{% snapshot products_snapshot %}

{{
    config(
        target_schema = 'SNAPSHOTS',
        unique_key    = 'product_id',
        strategy      = 'check',
        check_cols    = ['unit_price', 'stock_quantity', 'is_active']
    )
}}

SELECT
    product_id,
    product_name,
    category,
    unit_price,
    stock_quantity,
    is_active
FROM {{ ref('stg_products') }}

{% endsnapshot %}