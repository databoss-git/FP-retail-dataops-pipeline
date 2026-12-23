-- TICKET-103 [PRODUK]: Analisis Repeat Order Rate & Waktu Jeda Antar Transaksi Pelanggan

WITH ranked_orders AS (
    SELECT
        customer_id,
        order_id,
        order_date,
        total_amount,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at ASC) AS order_sequence,
        LAG(order_date) OVER (PARTITION BY customer_id ORDER BY created_at ASC) AS prev_order_date
    FROM `retail_staging.stg_orders`
    WHERE order_status = 'PAID'
)

SELECT
    customer_id,
    COUNT(order_id) AS total_paid_orders,
    SUM(total_amount) AS lifetime_value,
    ROUND(AVG(DATE_DIFF(order_date, prev_order_date, DAY)), 1) AS avg_days_between_orders
FROM ranked_orders
GROUP BY customer_id
HAVING COUNT(order_id) >= 2
ORDER BY lifetime_value DESC;
