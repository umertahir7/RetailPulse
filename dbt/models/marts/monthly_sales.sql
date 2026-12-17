
SELECT
    purchase_year,
    purchase_month,

    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(*) AS total_items_sold,

    SUM(price) AS total_product_revenue,
    SUM(freight_value) AS total_freight,

    SUM(price + freight_value) AS total_sales_amount

FROM {{ ref('stg_sales') }}

GROUP BY
    purchase_year,
    purchase_month
