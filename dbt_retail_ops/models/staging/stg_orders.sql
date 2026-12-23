WITH raw_orders AS (
    SELECT
        order_id,
        customer_id,
        UPPER(TRIM(order_status)) AS order_status,
        UPPER(TRIM(payment_method)) AS payment_method,
        CAST(discount_amount AS NUMERIC) AS discount_amount,
        CAST(total_amount AS NUMERIC) AS total_amount,
        TIMESTAMP(created_at) AS created_at,
        TIMESTAMP(updated_at) AS updated_at,
        DATE(created_at) AS order_date,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY TIMESTAMP(updated_at) DESC, TIMESTAMP(_extracted_at) DESC
        ) AS rn
    FROM `{{ env_var('GCP_PROJECT_ID') }}.retail_raw.orders`
)

SELECT
    order_id,
    customer_id,
    order_status,
    payment_method,
    discount_amount,
    total_amount,
    created_at,
    updated_at,
    order_date
FROM raw_orders
WHERE rn = 1
