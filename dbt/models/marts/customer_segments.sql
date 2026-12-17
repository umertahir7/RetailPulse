
WITH spending_thresholds AS (

    SELECT
        APPROX_PERCENTILE(TOTAL_PRODUCT_SPENDING, 0.25)
            AS p25_spending,

        APPROX_PERCENTILE(TOTAL_PRODUCT_SPENDING, 0.50)
            AS p50_spending,

        APPROX_PERCENTILE(TOTAL_PRODUCT_SPENDING, 0.75)
            AS p75_spending

    FROM {{ ref('stg_customers') }}

    WHERE TOTAL_ORDERS > 0

),

customer_classification AS (

    SELECT
        c.*,

        CASE
            WHEN COALESCE(c.total_orders, 0) = 0
                THEN 'No Purchase'

            WHEN c.total_orders = 1
                THEN 'One-Time Customer'

            WHEN c.total_orders BETWEEN 2 AND 5
                THEN 'Repeat Customer'

            ELSE 'Frequent Customer'
        END AS frequency_segment,

        CASE
            WHEN COALESCE(c.total_orders, 0) = 0
                THEN 'Not Applicable'

            WHEN c.total_product_spending <= t.p25_spending
                THEN 'Low Spending'

            WHEN c.total_product_spending <= t.p50_spending
                THEN 'Moderate Spending'

            WHEN c.total_product_spending <= t.p75_spending
                THEN 'High Spending'

            ELSE 'Top Spending'
        END AS spending_segment

    FROM {{ ref('stg_customers') }} AS c

    CROSS JOIN spending_thresholds AS t

)

SELECT
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,

    total_orders,
    total_items_purchased,
    total_product_spending,
    total_freight_paid,
    average_order_value,
    average_review_score,
    orders_reviewed,
    total_valid_reviews,

    frequency_segment,
    spending_segment

FROM customer_classification
