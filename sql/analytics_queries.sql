-- =========================================================
-- Online Retail II | Gold Layer Analytics
-- Database: retail_analytics
-- =========================================================


-- 1. Inspect fact_sales
-- Preview transaction-level data

SELECT *
FROM retail_analytics.fact_sales
LIMIT 10;


-- 2. Monthly Revenue
-- Aggregate revenue by invoice year and month

SELECT
    invoice_year,
    invoice_month,
    ROUND(SUM(revenue), 2) AS total_revenue
FROM retail_analytics.fact_sales
GROUP BY invoice_year, invoice_month
ORDER BY invoice_year, invoice_month;


-- 3. Top 10 Products by Revenue
-- CTE + aggregation + window function

WITH product_revenue AS (
    SELECT
        product_key,
        SUM(revenue) AS total_revenue
    FROM retail_analytics.fact_sales
    GROUP BY product_key
)
SELECT
    product_key,
    ROUND(total_revenue, 2) AS total_revenue,
    RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank
FROM product_revenue
ORDER BY revenue_rank
LIMIT 10;


-- 4. Revenue by Country
-- Fact-to-dimension join

SELECT
    c.country,
    ROUND(SUM(f.revenue), 2) AS total_revenue
FROM retail_analytics.fact_sales f
JOIN retail_analytics.dim_country c
    ON f.country_key = c.country_key
GROUP BY c.country
ORDER BY total_revenue DESC
LIMIT 10;
