-- The exact SQL behind the Metabase dashboard cards. This file is the
-- single source: metabase/setup_metabase.py parses the headers below
-- (name | display | row | col | size_x | size_y, 24-column grid) and
-- creates the cards, so the SQL can never drift from the dashboard.
-- In Metabase by hand: New question -> Native query -> paste one block.

-- Card: Total revenue | display: scalar | row: 0 | col: 0 | size_x: 12 | size_y: 3
SELECT ROUND(SUM(revenue), 2) AS total_revenue,
       COUNT(*) AS orders,
       ROUND(AVG(revenue), 2) AS avg_order_value
FROM analytics.fact_sales;

-- Card: Average order value | display: scalar | row: 0 | col: 12 | size_x: 12 | size_y: 3
SELECT avg_order_value, orders, total_revenue
FROM analytics.vw_avg_order_value;

-- Card: Revenue trend | display: line | row: 3 | col: 0 | size_x: 24 | size_y: 6
SELECT order_date AS sale_date,
       SUM(revenue) AS daily_revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY order_date
ORDER BY order_date;

-- Card: Revenue by category | display: bar | row: 9 | col: 0 | size_x: 12 | size_y: 6
SELECT category,
       SUM(revenue) AS revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY category
ORDER BY revenue DESC;

-- Card: Top products | display: table | row: 9 | col: 12 | size_x: 12 | size_y: 6
SELECT product, category, revenue, units_sold, product_rank
FROM analytics.vw_top_products
WHERE product_rank <= 10
ORDER BY product_rank;
