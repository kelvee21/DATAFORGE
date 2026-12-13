-- The exact SQL behind the Metabase dashboard cards. This file is the
-- single source: metabase/setup_metabase.py parses the headers below
-- (name | display | row | col | size_x | size_y, 24-column grid),
-- creates the cards, and updates any existing card whose SQL or display
-- no longer matches, so the dashboard cannot drift from this file.
-- Every card reads one of the KPI views in
-- include/sql/create_analytics_postgres.sql, so each number has one
-- definition. A scalar card shows the first column of its first row.
-- In Metabase by hand: New question -> Native query -> paste one block.

-- Card: Total revenue | display: scalar | row: 0 | col: 0 | size_x: 8 | size_y: 3
SELECT total_revenue
FROM analytics.vw_avg_order_value;

-- Card: Orders | display: scalar | row: 0 | col: 8 | size_x: 8 | size_y: 3
SELECT orders
FROM analytics.vw_avg_order_value;

-- Card: Average order value | display: scalar | row: 0 | col: 16 | size_x: 8 | size_y: 3
SELECT avg_order_value
FROM analytics.vw_avg_order_value;

-- Card: Monthly revenue trend | display: line | row: 3 | col: 0 | size_x: 24 | size_y: 6
SELECT sale_month, monthly_revenue, orders
FROM analytics.vw_monthly_revenue
ORDER BY sale_month;

-- Card: Revenue by category | display: bar | row: 9 | col: 0 | size_x: 12 | size_y: 6
SELECT category, revenue, orders
FROM analytics.vw_revenue_by_category
ORDER BY revenue DESC;

-- Card: Top products | display: table | row: 9 | col: 12 | size_x: 12 | size_y: 6
SELECT product, category, revenue, units_sold, product_rank
FROM analytics.vw_top_products
WHERE product_rank <= 10
ORDER BY product_rank;
