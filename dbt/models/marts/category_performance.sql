
SELECT
    COALESCE(
        p.product_category_name_english,
        p.product_category_name,
        'Uncategorized'
    ) AS product_category,

    COUNT(*) AS total_items_sold,
    COUNT(DISTINCT s.order_id) AS total_orders,
    COUNT(DISTINCT s.product_id) AS unique_products,

    SUM(s.price) AS total_revenue,
    SUM(s.freight_value) AS total_freight,

    AVG(s.price) AS average_selling_price,

    SUM(s.price + s.freight_value) AS total_sales_amount

FROM {{ ref('stg_sales') }} AS s

INNER JOIN {{ ref('stg_products') }} AS p
    ON s.product_id = p.product_id

GROUP BY
    COALESCE(
        p.product_category_name_english,
        p.product_category_name,
        'Uncategorized'
    )
