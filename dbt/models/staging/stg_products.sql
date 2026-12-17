{{ config(materialized='view') }}

SELECT
    PRODUCT_ID AS product_id,
    PRODUCT_CATEGORY_NAME AS product_category_name,
    PRODUCT_CATEGORY_NAME_ENGLISH AS product_category_name_english,

    PRODUCT_NAME_LENGHT AS product_name_length,
    PRODUCT_DESCRIPTION_LENGHT AS product_description_length,
    PRODUCT_PHOTOS_QTY AS product_photos_qty,

    PRODUCT_WEIGHT_G AS product_weight_g,
    PRODUCT_LENGTH_CM AS product_length_cm,
    PRODUCT_HEIGHT_CM AS product_height_cm,
    PRODUCT_WIDTH_CM AS product_width_cm,

    ITEMS_SOLD AS items_sold,
    TOTAL_ORDERS AS total_orders,
    TOTAL_PRODUCT_REVENUE AS total_product_revenue,
    AVERAGE_SELLING_PRICE AS average_selling_price,
    TOTAL_FREIGHT AS total_freight,

    HAS_MISSING_CATEGORY AS has_missing_category,
    HAS_MISSING_WEIGHT AS has_missing_weight,
    HAS_NON_POSITIVE_WEIGHT AS has_non_positive_weight,
    HAS_MISSING_DIMENSIONS AS has_missing_dimensions,
    HAS_MISSING_PRODUCT_ATTRIBUTES AS has_missing_product_attributes

FROM {{ source('retailpulse_gold', 'gold_products') }}