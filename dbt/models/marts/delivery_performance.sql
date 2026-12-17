
SELECT
    customer_state,

    COUNT(*) AS total_orders,

    COUNT_IF(delivered_customer_date IS NOT NULL)
        AS delivered_orders,

    COUNT_IF(is_late_delivery = TRUE)
        AS late_deliveries,

    COUNT_IF(is_late_delivery = FALSE)
        AS early_or_on_time_deliveries,

    COUNT_IF(has_missing_actual_delivery = TRUE)
        AS missing_actual_deliveries,

    ROUND(
        COUNT_IF(is_late_delivery = TRUE) * 100.0
        / NULLIF(COUNT_IF(is_late_delivery IS NOT NULL), 0),
        2
    ) AS late_delivery_rate,

    ROUND(AVG(actual_delivery_days), 2)
        AS average_delivery_days,

    ROUND(AVG(delivery_delay_days), 2)
        AS average_delay_days

FROM {{ ref('stg_delivery') }}

GROUP BY customer_state
