CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS analytics.fct_orders (
    order_id BIGINT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    order_date DATE NOT NULL,
    amount_usd NUMERIC(12, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.mart_legacy_unused (
    id BIGINT PRIMARY KEY,
    created_at DATE NOT NULL
);

INSERT INTO analytics.fct_orders
SELECT
    i,
    'tenant_' || (i % 50),
    DATE '2025-01-01' + (i % 365),
    (10 + (i % 500))::numeric(12, 2)
FROM generate_series(1, 25000) AS s(i)
ON CONFLICT DO NOTHING;

-- Seed sample queries into pg_stat_statements so `costgraft pull postgres` finds real activity
SELECT COUNT(*) FROM analytics.fct_orders WHERE EXTRACT(YEAR FROM order_date) = 2025;
SELECT * FROM analytics.fct_orders WHERE tenant_id = 'tenant_7';
