{{ config(materialized='view') }}

SELECT
    ORDER_ID AS order_id,
    ORDER_ITEM_ID AS order_item_id,
    PRODUCT_ID AS product_id,
    CUSTOMER_ID AS customer_id,
    ORDER_STATUS AS order_status,
    PRICE AS price,
    FREIGHT_VALUE AS freight_value,
    PURCHASE_DATE AS purchase_date,
    PURCHASE_YEAR AS purchase_year,
    PURCHASE_MONTH AS purchase_month,

FROM {{ source('retailpulse_gold', 'gold_sales') }}