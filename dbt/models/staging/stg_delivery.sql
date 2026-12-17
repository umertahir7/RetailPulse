{{ config(materialized='view') }}

SELECT
    ORDER_ID AS order_id,
    CUSTOMER_ID AS customer_id,
    ORDER_STATUS AS order_status,

    ORDER_PURCHASE_TIMESTAMP AS purchase_timestamp,
    ORDER_APPROVED_AT AS approved_at,
    ORDER_DELIVERED_CARRIER_DATE AS delivered_carrier_date,
    ORDER_DELIVERED_CUSTOMER_DATE AS delivered_customer_date,
    ORDER_ESTIMATED_DELIVERY_DATE AS estimated_delivery_date,

    CUSTOMER_CITY AS customer_city,
    CUSTOMER_STATE AS customer_state,
    CUSTOMER_ZIP_CODE_PREFIX AS customer_zip_code_prefix,

    ACTUAL_DELIVERY_DAYS AS actual_delivery_days,
    ESTIMATED_DELIVERY_DAYS AS estimated_delivery_days,
    DELIVERY_DELAY_DAYS AS delivery_delay_days,

    IS_LATE_DELIVERY AS is_late_delivery,
    HAS_MISSING_ACTUAL_DELIVERY AS has_missing_actual_delivery,
    HAS_MISSING_ESTIMATED_DELIVERY AS has_missing_estimated_delivery,
    HAS_DELIVERY_TIMESTAMP_ISSUE AS has_delivery_timestamp_issue

FROM {{ source('retailpulse_gold', 'gold_delivery') }}