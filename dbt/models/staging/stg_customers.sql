{{ config(materialized='view') }}

SELECT
    CUSTOMER_UNIQUE_ID AS customer_unique_id,
    CUSTOMER_ZIP_CODE_PREFIX AS customer_zip_code_prefix,
    CUSTOMER_CITY AS customer_city,
    CUSTOMER_STATE AS customer_state,

    TOTAL_ORDERS AS total_orders,
    TOTAL_ITEMS_PURCHASED AS total_items_purchased,
    TOTAL_PRODUCT_SPENDING AS total_product_spending,
    TOTAL_FREIGHT_PAID AS total_freight_paid,
    AVERAGE_ORDER_VALUE AS average_order_value,

    AVERAGE_REVIEW_SCORE AS average_review_score,
    ORDERS_REVIEWED AS orders_reviewed,
    TOTAL_VALID_REVIEWS AS total_valid_reviews

FROM {{ source('retailpulse_gold', 'gold_customers') }}