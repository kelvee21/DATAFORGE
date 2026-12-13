-- Analytics schema, kept in its own schema apart from Airflow's metadata tables.
-- Grain: one fact row per valid source sale. order_id is the natural key from
-- the CSV, so re-running a file can never double-load (ON CONFLICT DO NOTHING).
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.fact_sales (
    order_id    UUID PRIMARY KEY,
    order_date  DATE NOT NULL,
    customer_id VARCHAR(20) NOT NULL,
    product     VARCHAR(100) NOT NULL,
    category    VARCHAR(50) NOT NULL,
    quantity    INTEGER NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    revenue     NUMERIC(12, 2) NOT NULL CHECK (revenue >= 0),
    source_file VARCHAR(255) NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_order_date ON analytics.fact_sales (order_date);
CREATE INDEX IF NOT EXISTS idx_fact_sales_category ON analytics.fact_sales (category);
-- The DAG counts each file's loaded rows by source_file; without this the
-- count scans the whole table, so every load gets slower as data grows.
CREATE INDEX IF NOT EXISTS idx_fact_sales_source_file ON analytics.fact_sales (source_file);

-- One row per processed source file, for auditing and idempotency:
-- the DAG skips any raw/ key already recorded here. source_etag is the
-- MinIO ETag (content hash) of the object that was loaded, so archiving
-- can tell the loaded object apart from a later re-upload under the same key.
CREATE TABLE IF NOT EXISTS analytics.etl_run_log (
    run_log_key   BIGSERIAL PRIMARY KEY,
    source_file   VARCHAR(255) NOT NULL UNIQUE,
    source_etag   VARCHAR(64),
    input_rows    INTEGER NOT NULL,
    loaded_rows   INTEGER NOT NULL,
    rejected_rows INTEGER NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Upgrades a run log created before source_etag existed (no-op otherwise).
ALTER TABLE analytics.etl_run_log ADD COLUMN IF NOT EXISTS source_etag VARCHAR(64);

-- KPI views. Every Metabase card (metabase/queries.sql) reads one of these,
-- so each KPI has exactly one definition, reviewed here in git.
CREATE OR REPLACE VIEW analytics.vw_daily_revenue AS
SELECT order_date AS sale_date,
       ROUND(SUM(revenue), 2) AS daily_revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY order_date;

-- Month grain for the dashboard trend: ~500 sales over a year is about one
-- order a day, so a daily line is mostly noise.
CREATE OR REPLACE VIEW analytics.vw_monthly_revenue AS
SELECT DATE_TRUNC('month', order_date)::date AS sale_month,
       ROUND(SUM(revenue), 2) AS monthly_revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY DATE_TRUNC('month', order_date);

CREATE OR REPLACE VIEW analytics.vw_revenue_by_category AS
SELECT category,
       ROUND(SUM(revenue), 2) AS revenue,
       COUNT(*) AS orders
FROM analytics.fact_sales
GROUP BY category;

CREATE OR REPLACE VIEW analytics.vw_top_products AS
SELECT product,
       category,
       ROUND(SUM(revenue), 2) AS revenue,
       SUM(quantity) AS units_sold,
       ROW_NUMBER() OVER (ORDER BY SUM(revenue) DESC, product) AS product_rank
FROM analytics.fact_sales
GROUP BY product, category;

CREATE OR REPLACE VIEW analytics.vw_avg_order_value AS
SELECT ROUND(AVG(revenue), 2) AS avg_order_value,
       COUNT(*) AS orders,
       ROUND(SUM(revenue), 2) AS total_revenue
FROM analytics.fact_sales;
