-- The exact SQL behind the Metabase dashboard cards.
-- In Metabase: New question -> Native query -> paste one block -> save to the dashboard.

-- Card 1: total revenue + order count (scalar)
SELECT ROUND(SUM(revenue), 2) AS total_revenue,
       COUNT(*) AS orders,
       ROUND(AVG(revenue), 2) AS avg_order_value
FROM analytics.fact_sales;

-- Card 2: revenue trend over time (line chart)
SELECT order_date AS sale_date,
       SUM(revenue) AS daily_revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY order_date
ORDER BY order_date;

-- Card 3: revenue by category (bar chart)
SELECT category,
       SUM(revenue) AS revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY category
ORDER BY revenue DESC;

-- Card 4: top products by revenue (table, rank column gives the ordering)
SELECT product, category, revenue, units_sold, product_rank
FROM analytics.vw_top_products
WHERE product_rank <= 10
ORDER BY product_rank;

-- Card 5: average order value (scalar, same source as card 1's KPI)
SELECT avg_order_value, orders, total_revenue
FROM analytics.vw_avg_order_value;
