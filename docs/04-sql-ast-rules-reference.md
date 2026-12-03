# 04. How CostGraft Works: Why, What & Complete `sqlglot` Rule Reference

This document explains **why** CostGraft exists, **what** all 15 `sqlglot` AST rules (`LP001`–`LP015`) catch, and **how** the AST analyzer, lineage graph, zombie detector, and Parquet benchmark engine work under the hood.

---

## 1. Why CostGraft Uses `sqlglot` ASTs (Instead of Regex or LLMs)

If you try to lint SQL with regular expressions (`re.search(r"SELECT \*", sql)`), you immediately hit false positives and missed bugs:
- `SELECT COUNT(*) FROM orders` looks like `SELECT *` to a naive string search, even though `COUNT(*)` reads **0 data columns** in Parquet.
- Comments (`-- SELECT *`), string literals (`WHERE note = 'YEAR(date)'`), multi-line CTEs, and dialect differences (`Snowflake` vs. `BigQuery` vs. `DuckDB` vs. `Postgres`) break regexes constantly.
- Regexes cannot trace **which column in table A** became **which metric in table C** across 4 intermediate dbt models.

**How `sqlglot` solves this:** `sqlglot.parse_one(sql, read=dialect)` turns raw SQL text into a typed **Abstract Syntax Tree (AST)**. Every `SELECT`, `WHERE`, `JOIN`, `Cast`, `Year`, `CTE`, and `Table` is a structured Python node. CostGraft walks that tree deterministically in microseconds with zero external API calls.

---

## 2. How CostGraft Works End-to-End

1. **Ingest (`src/ledger/ingest/`):**
   - Normalizes logs from DuckDB JSON profiles, Snowflake `QUERY_HISTORY`, BigQuery `INFORMATION_SCHEMA.JOBS`, or Postgres `pg_stat_statements` into `QueryEvent` records.
   - Reads dbt SQL models (`{{ config(...) }}`, `{{ ref(...) }}`, `{{ source(...) }}`) and `schedules.yml`.
2. **AST Parsing & Predicate Extraction (`src/ledger/analyzer/ast_rules.py`):**
   - Resolves table aliases and CTE names so CTE references aren't mistaken for physical tables.
   - Runs all **15 AST rules (`LP001`–`LP015`)** and extracts every `WHERE` predicate with its operator and SARGability flag.
3. **Column-Level Lineage & Cost Graph (`src/ledger/analyzer/lineage.py`):**
   - Calls `sqlglot.lineage.lineage(...)` per projected column to build `(source_table, source_column) -> (target_table, target_column, transform_kind)` edges.
4. **Transitive Zombie & Partition Detectors (`src/ledger/detectors/`):**
   - **Zombies (`zombies.py`):** Runs BFS over downstream model dependencies. A staging table whose *only* downstream consumer is a dead mart is flagged as a **transitive zombie**.
   - **Partition/Cluster (`partitioning.py`):** Weighs `WHERE` predicates by `bytes_scanned` and column cardinality (`distinct_count`) to pick `PARTITION BY` (dates/low-cardinality) and `CLUSTER BY` (tenant/customer keys).
   - **Physical Proof (`benchmark.py`):** Rewrites real Parquet files sorted by recommended keys and runs DuckDB `EXPLAIN (ANALYZE, FORMAT JSON)` to verify actual `bytes_scanned` and row-group pruning.
5. **PR Patches & CI Gate (`src/ledger/patches/`, `src/ledger/analyzer/sql_gate.py`):**
   - Generates unified `.patch` diffs (`ZMB-*`, `SCH-*`, `PRT-*`, `SQL-*`) and powers `costgraft check` (CI/pre-commit gate) and `costgraft open-pr`.

---

## 3. Complete `sqlglot` AST Rule Reference (`LP001`–`LP015`)

| Rule ID | Severity | What It Detects | Why It Hurts Cost / Speed | How to Fix |
|---|---|---|---|---|
| `LP001_SELECT_STAR` | HIGH | `SELECT *` or `t.*` (skips `COUNT(*)`) | Defeats columnar projection in Parquet/Snowflake/BigQuery; reads every wide string/JSON column. | Project only the columns you actually need. |
| `LP002_NON_SARGABLE_PREDICATE` | CRITICAL | `YEAR(col) = 2026`, `CAST(col AS VARCHAR) LIKE '2026-11%'`, `DATE(ts) = ...` | Wrapping filter columns disables min/max zone maps and partition pruning, forcing 100% scans. | Rewrite with range bounds: `col >= DATE '2026-01-01' AND col < DATE '2027-01-01'`. |
| `LP003_UNBOUNDED_FULL_SCAN` | HIGH | Consumer `SELECT` with no `WHERE` and no `LIMIT` on large tables | Scans every partition/row group unnecessarily. | Add a partition date filter or `LIMIT`. |
| `LP004_CROSS_JOIN` | CRITICAL | `CROSS JOIN` or unpredicated `JOIN` without `ON`/`USING` | Produces $O(N \times M)$ row explosion, spilling memory to disk. | Add an explicit `ON <join_key>` predicate. |
| `LP005_REDUNDANT_CTE_ORDER_BY` | MEDIUM | `ORDER BY` inside a CTE or subquery without `LIMIT` | Wastes distributed sort memory; outer query order isn't guaranteed anyway. | Remove `ORDER BY` from CTEs; sort only in the final `SELECT`. |
| `LP006_LEADING_WILDCARD_LIKE` | MEDIUM | `LIKE '%pattern'` / `ILIKE '%pattern'` | Leading `%` breaks prefix/zone-map pruning. | Extract domain/prefix columns upstream or use a search index. |
| `LP007_UNION_WITHOUT_ALL` | MEDIUM | `UNION` (instead of `UNION ALL`) | Triggers an expensive global distinct/shuffle across all rows. | Use `UNION ALL` when branches are disjoint or duplicates are fine. |
| `LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT` | LOW | Top-level `SELECT ... ORDER BY ...` without `LIMIT` | Funnels all sorted rows onto a single coordinator node. | Add `LIMIT` or sort in the BI visualization layer. |
| `LP009_SELECT_DISTINCT_STAR` | HIGH | `SELECT DISTINCT *` or `SELECT DISTINCT` across 6+ columns | Shuffles wide rows across the cluster; often hides a broken join fan-out. | Fix the upstream join cardinality or deduplicate by primary key (`QUALIFY ROW_NUMBER()`). |
| `LP010_NOT_IN_SUBQUERY` | HIGH | `WHERE id NOT IN (SELECT ...)` | Correctness bug if subquery returns any `NULL` (yields 0 rows) + forces slow null-aware anti-joins. | Rewrite using `WHERE NOT EXISTS (...)` or `LEFT JOIN ... WHERE right.key IS NULL`. |
| `LP011_JOIN_KEY_CAST_OR_FUNCTION` | CRITICAL | `JOIN ... ON CAST(a.id AS VARCHAR) = b.id` or `ON LOWER(a.email) = ...` | Disables hash-join bloom filters and join-key clustering pushdown. | Cast/normalize join keys upstream in staging models. |
| `LP012_OR_IN_JOIN_CONDITION` | HIGH | `JOIN ... ON a.id = b.id OR a.alt_id = b.id` | Degrades distributed hash joins into $O(N \times M)$ nested-loop joins. | Split into two hash-joined queries combined with `UNION ALL`. |
| `LP013_CORRELATED_SCALAR_SUBQUERY` | HIGH | Scalar subquery inside `SELECT (...)` projection | Forces per-row nested re-evaluation or complex decorrelation. | Pre-aggregate in a CTE and join via `LEFT JOIN` or use window functions. |
| `LP014_MULTI_COUNT_DISTINCT` | MEDIUM | 2+ `COUNT(DISTINCT ...)` calls in one `SELECT` | Each `COUNT(DISTINCT)` triggers an additional full shuffle pass. | Use `APPROX_COUNT_DISTINCT` / HLL or pre-aggregate distinct keys in a CTE. |
| `LP015_REPEATED_TABLE_SCAN` | MEDIUM | Same physical table scanned 2+ times without a `WITH` CTE | Multiplies storage I/O by reading the same table repeatedly. | Read and filter once inside a shared `WITH base AS (...)` CTE. |

---

## 4. Before & After Examples

### `LP010` (`NOT IN (SELECT ...)` → `NOT EXISTS`)
```sql
-- BAD: Returns 0 rows if any customer_id in dim_customers is NULL, and blocks fast anti-join
SELECT order_id FROM analytics.fct_orders
WHERE customer_id NOT IN (SELECT customer_id FROM analytics.dim_customers);

-- GOOD: Null-safe hash anti-join
SELECT o.order_id FROM analytics.fct_orders o
WHERE NOT EXISTS (
    SELECT 1 FROM analytics.dim_customers c WHERE c.customer_id = o.customer_id
);
```

### `LP011` (`CAST` on `JOIN` key → clean staging keys)
```sql
-- BAD: Disables bloom-filter join pruning
SELECT o.order_id, c.email
FROM analytics.fct_orders o
JOIN analytics.dim_customers c ON CAST(o.customer_id AS VARCHAR) = c.customer_id_str;

-- GOOD: Normalize types once in stg_customers, then join raw columns
SELECT o.order_id, c.email
FROM analytics.fct_orders o
JOIN analytics.dim_customers c ON o.customer_id = c.customer_id;
```

### `LP015` (Repeated Table Scan → Shared CTE)
```sql
-- BAD: Scans fct_orders twice from Parquet/warehouse storage
SELECT a.tenant_id, a.amt / b.total_amt
FROM analytics.fct_orders a
JOIN (SELECT tenant_id, SUM(amount_usd) AS total_amt FROM analytics.fct_orders GROUP BY 1) b
  ON a.tenant_id = b.tenant_id;

-- GOOD: Single scan via window function or shared CTE
SELECT tenant_id, amount_usd / SUM(amount_usd) OVER (PARTITION BY tenant_id)
FROM analytics.fct_orders;
```
