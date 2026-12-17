SELECT
    purchase_year,
    purchase_month
FROM {{ ref('monthly_sales') }}
GROUP BY
    purchase_year,
    purchase_month
HAVING COUNT(*) > 1