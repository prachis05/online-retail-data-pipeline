SELECT
    invoice_year,
    invoice_month,
    ROUND(SUM(revenue), 2) AS total_revenue
FROM retail_analytics.fact_sales
GROUP BY invoice_year, invoice_month
ORDER BY invoice_year, invoice_month;
