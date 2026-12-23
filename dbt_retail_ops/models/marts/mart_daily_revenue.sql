WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
)

SELECT
    order_date,
    payment_method,
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN order_id END) AS paid_orders,
    COUNT(DISTINCT CASE WHEN order_status = 'REFUNDED' THEN order_id END) AS refunded_orders,
    SUM(CASE WHEN order_status = 'PAID' THEN total_amount + discount_amount ELSE 0 END) AS gross_revenue,
    SUM(CASE WHEN order_status = 'PAID' THEN discount_amount ELSE 0 END) AS total_discount,
    SUM(CASE WHEN order_status = 'PAID' THEN total_amount ELSE 0 END) AS net_revenue,
    SUM(CASE WHEN order_status = 'REFUNDED' THEN total_amount ELSE 0 END) AS refunded_amount
FROM orders
GROUP BY 1, 2
