# 01. Warehouse FinOps Concepts for Beginners

If you are new to Data Engineering or FinOps (Cloud Financial Operations), this guide explains **why** data warehouses waste money—and the exact computer science behind how **CostGraft** catches it.

---

## 1. Why `SELECT *` Is Expensive in Modern Warehouses

In traditional row-oriented databases (like Postgres for app transactions), columns of a single row sit next to each other on disk.

In modern analytical warehouses and data lakes (**Parquet, Snowflake, BigQuery, DuckDB**), data is stored **columnarly**—all values of `order_id` are stored together, all values of `amount_usd` together, and all values of `order_notes` together.

- If a table has **30 columns** (100 GB total) and you only need `order_date` and `amount_usd` (3 GB total):
  - `SELECT order_date, amount_usd FROM orders` reads **3 GB**.
  - `SELECT * FROM orders` forces the engine to read **all 100 GB**.
- On pay-per-byte engines like BigQuery (\$5–\$6.25/TB scanned), a single recurring `SELECT *` dashboard or notebook query can waste hundreds of dollars every month.

> **How CostGraft catches it:** Rule `LP001_SELECT_STAR` in `src/ledger/analyzer/ast_rules.py` inspects the SQL Abstract Syntax Tree (AST) for `SELECT *` while smartly ignoring `COUNT(*)`.

---

## 2. SARGable vs. Non-SARGable Predicates (Why Functions Kill Pruning)

**SARGable** stands for *Search ARGument-able*—meaning the query engine can use indexes, partition metadata, or Parquet min/max statistics to **skip** data without reading it.

Look at these two queries that return the exact same rows:

```sql
-- BAD (Non-SARGable): forces a full scan of every partition!
SELECT * FROM analytics.fct_orders
WHERE YEAR(order_date) = 2026;

-- GOOD (SARGable): engine skips 2024 and 2025 partitions completely!
SELECT order_id, order_date, amount_usd FROM analytics.fct_orders
WHERE order_date >= DATE '2026-01-01' AND order_date < DATE '2027-01-01';
```

Why does `YEAR(order_date) = 2026` break pruning? Because the warehouse stores min/max statistics for `order_date` (e.g., `min = 2025-01-01, max = 2025-12-31`), **not** for `YEAR(order_date)`. Wrapping the column in `YEAR(...)` or `CAST(order_date AS VARCHAR)` forces the engine to read every row first and compute the function on it.

> **How CostGraft catches it:** Rule `LP002_NON_SARGABLE_PREDICATE` detects functions/casts inside `WHERE` clauses and automatically generates the exact range-bound rewrite!

---

## 3. Parquet Row Groups & Zone Maps (Clustering Explained)

A Parquet file isn't one giant blob—it is split into **Row Groups** (chunks of e.g. 10,000–100,000 rows). For every row group, Parquet stores a small header called a **Zone Map** containing the `min` and `max` value of each column in that chunk.

- **Unsorted table:** If `tenant_7`'s orders are randomly scattered across all 30 row groups, every row group has `min = 'tenant_1'` and `max = 'tenant_9'`. When you query `WHERE tenant_id = 'tenant_7'`, DuckDB/Snowflake must read **30/30 row groups (100%)**.
- **Sorted / Clustered table (`ORDER BY tenant_id, order_date`):** All of `tenant_7`'s rows live together in 1 or 2 row groups! The engine checks the zone-map headers and **skips 28/30 row groups (93.3% pruned)** before even decompressing the data.

CostGraft proves this live on your machine using real DuckDB + PyArrow benchmarks in `src/ledger/detectors/benchmark.py`.

---

## 4. Direct Zombies vs. Transitive Zombie Subgraphs

A **Zombie Table** (or **Dead Mart**) is a table that is rebuilt on a schedule (daily/hourly in dbt or Airflow), burning compute credits every single day, even though **nobody queries it**.

Why is naive zombie detection wrong? Imagine this pipeline:

```text
raw_legacy_clicks  ──▶  staging.stg_legacy_clicks  ──▶  analytics.mart_legacy_cohort_2024  ──▶ (0 BI/analyst reads!)
```

If you only count reads per table:
- `mart_legacy_cohort_2024` has **0 reads** → flagged as dead.
- `stg_legacy_clicks` has **120 reads** (from `mart_legacy_cohort_2024`'s rebuild job!) → a naive detector thinks `stg_legacy_clicks` is "active"!

**How CostGraft solves it:** CostGraft builds the full model dependency DAG and checks **downstream consumer reachability** (`src/ledger/detectors/zombies.py`). Because `stg_legacy_clicks` *only* feeds `mart_legacy_cohort_2024`—which has 0 BI/analyst reads—CostGraft flags **both** as a **Transitive Zombie Subgraph** and generates PR patches to disable both.

---

## Next Step

Read [02. Codebase Walkthrough](02-codebase-walkthrough.md) to see how these concepts map to Python modules in `src/ledger/`.
