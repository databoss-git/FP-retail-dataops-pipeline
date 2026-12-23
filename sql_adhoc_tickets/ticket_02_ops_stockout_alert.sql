-- TICKET-102 [OPERASIONAL]: Identifikasi Produk dengan Stok Kritis (< 15 unit) & Estimasi Hari Habis (Days of Inventory)

WITH product_sales_velocity AS (
    SELECT
        oi.product_id,
        SUM(oi.quantity) AS units_sold_last_7d,
        ROUND(SUM(oi.quantity) / 7.0, 2) AS avg_daily_sales
    FROM `retail_raw.order_items` oi
    JOIN `retail_staging.stg_orders` o
        ON oi.order_id = o.order_id
    WHERE o.order_status = 'PAID'
      AND o.order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
    GROUP BY oi.product_id
)

SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.stock_qty AS current_stock,
    COALESCE(v.avg_daily_sales, 0) AS avg_daily_sales,
    ROUND(SAFE_DIVIDE(p.stock_qty, v.avg_daily_sales), 1) AS estimated_days_until_stockout,
    CASE
        WHEN p.stock_qty = 0 THEN 'OUT_OF_STOCK'
        WHEN p.stock_qty < 15 THEN 'CRITICAL_REORDER'
        ELSE 'HEALTHY'
    END AS stock_status
FROM `retail_raw.products` p
LEFT JOIN product_sales_velocity v
    ON p.product_id = v.product_id
WHERE p.stock_qty < 15
ORDER BY current_stock ASC;
