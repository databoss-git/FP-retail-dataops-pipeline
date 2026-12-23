-- TICKET-101 [FINANCE]: Rekonsiliasi Gross vs Net Revenue & Deteksi Selisih Refund Harian
-- Optimasi: Menggunakan filter partisi order_date & CTE terstruktur untuk meminimalkan bytes processed di BigQuery.

WITH daily_summary AS (
    SELECT
        order_date,
        SUM(gross_revenue) AS total_gross,
        SUM(total_discount) AS total_discount,
        SUM(net_revenue) AS total_net,
        SUM(refunded_amount) AS total_refund
    FROM `retail_marts.mart_daily_revenue`
    WHERE order_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
    GROUP BY order_date
)

SELECT
    order_date,
    total_gross,
    total_discount,
    total_net,
    total_refund,
    -- Hitung perubahan omzet bersih dibandingkan hari sebelumnya (H-1)
    LAG(total_net) OVER (ORDER BY order_date) AS prev_day_net_revenue,
    ROUND(
        SAFE_DIVIDE(total_net - LAG(total_net) OVER (ORDER BY order_date), LAG(total_net) OVER (ORDER BY order_date)) * 100,
        2
    ) AS wow_growth_pct
FROM daily_summary
ORDER BY order_date DESC;
