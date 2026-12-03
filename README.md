# CostGraft — Warehouse FinOps, Lineage & SQL Anti-Pattern Profiler

> **"Dead Mart & Cost Killer"**: Parse SQL ASTs with `sqlglot`, trace column-level lineage & cost attribution, detect transitive zombie tables and partition-pruning failures, verify fixes with real DuckDB `EXPLAIN (ANALYZE, FORMAT JSON)` + Parquet benchmarks, gate PRs in CI, and open automated FinOps fix PRs.

[![CI](https://github.com/srikarr3/costgraft/actions/workflows/ci.yml/badge.svg)](https://github.com/srikarr3/costgraft/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)

---

## Why This Exists (In Plain English)

Data teams silently burn thousands of dollars per month on three preventable mistakes:
1. **Zombie Marts:** dbt/Airflow models rebuilt every day or hour that **nobody queries** (including upstream staging tables whose only reader is another dead mart).
2. **Partition-Pruning Failures:** Filtering large tables with `WHERE YEAR(order_date) = 2026` or missing `PARTITION BY` / `CLUSTER BY` keys, forcing 100% full-table scans.
3. **Costly SQL Anti-Patterns:** `SELECT *` on wide columnar tables, accidental `CROSS JOIN`s, leading wildcards (`LIKE '%@gmail.com'`), `UNION` instead of `UNION ALL`, and redundant `ORDER BY` inside CTEs.

**CostGraft** connects query logs + dbt metadata into one lineage-aware cost graph—and generates reviewable `.patch` diffs (or opens a GitHub PR) to fix them.

---

## Learn Along With Me (First-Timer Guides)

New to Data Engineering, `sqlglot`, or Parquet internals? Start here:
1. **[01. Warehouse FinOps Concepts for Beginners](docs/01-finops-concepts-for-beginners.md)** — Why `SELECT *`, `YEAR(date)`, unsorted Parquet row groups, and transitive zombies waste money.
2. **[02. Codebase Walkthrough](docs/02-codebase-walkthrough.md)** — Guided tour of every folder in `src/ledger/` and how `pipeline.py` connects them.
3. **[03. Hands-On Lab (15 Minutes)](docs/03-hands-on-lab.md)** — Run the demo, inspect the lineage graph & `.patch` diffs, and write your own `sqlglot` AST rule.
4. **[04. Complete `sqlglot` Rules & Architecture Guide](docs/04-sql-ast-rules-reference.md)** — Why, What & How for all 15 AST rules (`LP001`–`LP015`) with before/after SQL examples.
5. **[Contributing Guide](CONTRIBUTING.md)** — Good first issues & how to open your first PR.

---

## Architecture

```text
  Warehouse Logs & Metadata               sqlglot AST & Lineage                 Actionable Outputs
┌───────────────────────────┐         ┌───────────────────────────┐       ┌─────────────────────────────┐
│ • Live Postgres/SF/BQ     │         │ • 15 AST Anti-Pattern Rule│       │ • Unified Diff PR Patches   │
│ • DuckDB JSON Profiles    │────────▶│ • Column-Level Lineage    │──────▶│ • Automated GitHub PR Bot   │
│ • Snowflake QUERY_HISTORY │         │ • Transitive Zombie BFS   │       │ • CI / Pre-Commit SQL Gate  │
│ • BigQuery JOBS Schema    │         │ • Partition/Cluster Score │       │ • DuckDB EXPLAIN Benchmarks │
│ • dbt Models & Schedules  │         │                           │       │ • Interactive HTML / FastAPI│
└───────────────────────────┘         └───────────────────────────┘       └─────────────────────────────┘
```

---

## Verified 3,000,000-Row Scale Benchmark (`DuckDB EXPLAIN ANALYZE`)

Running `costgraft bench-scale --rows 3000000` compares an unsorted 3M-row multi-tenant Parquet dataset against a `(tenant_id, event_date)` clustered layout using DuckDB's real `EXPLAIN (ANALYZE, FORMAT JSON)` engine metrics:

| Metric | Before (Unsorted Parquet) | After (Clustered Parquet) | Improvement |
|---|---:|---:|---:|
| **Median Query Latency** | `67.08 ms` | `15.82 ms` | **`4.24x` faster** |
| **DuckDB Bytes Scanned** | `18,868,733 B` | `145,606 B` | **`-99.2%` bytes scanned** |
| **Row Groups Scanned** | `59 / 59` | `1 / 59` | **`58 / 59` row groups pruned** |

---

## Quickstart (Runs 100% Locally, No Cloud Account Needed)

### macOS / Linux
```bash
git clone https://github.com/srikarr3/costgraft.git
cd costgraft

python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# 1. Build real DuckDB + Parquet warehouse, dbt project, and 30-day query logs
costgraft init-demo

# 2. Run AST analysis, column lineage, zombie detection, Parquet benchmarks & PR patches
costgraft analyze

# 3. Launch the interactive dashboard & JSON API (http://127.0.0.1:8787)
costgraft serve
```

### Windows (PowerShell)
```powershell
git clone https://github.com/srikarr3/costgraft.git
cd costgraft

uv venv .venv   # or: python -m venv .venv
uv pip install -e ".[dev]" --python .venv/Scripts/python.exe

.venv\Scripts\costgraft.exe init-demo
.venv\Scripts\costgraft.exe analyze
.venv\Scripts\costgraft.exe serve
```

---

## All CLI Commands

| Command | What It Does |
|---|---|
| `costgraft init-demo` | Builds local DuckDB + Parquet lake, sample dbt project, and 30-day query logs |
| `costgraft analyze` | Runs full E2E FinOps audit, `EXPLAIN ANALYZE` benchmarks, HTML/MD/JSON reports, and `.patch` diffs |
| `costgraft bench-scale --rows 3000000` | Runs a 3M-row real DuckDB `EXPLAIN ANALYZE` Parquet clustering benchmark |
| `costgraft check <paths> --fail-on high` | CI / pre-commit SQL gate blocking expensive SQL anti-patterns before merge (also in [finops-pr-bot.yml](.github/workflows/finops-pr-bot.yml) & [.pre-commit-hooks.yaml](.pre-commit-hooks.yaml)) |
| `costgraft pull postgres --dsn ...` | Pulls live `pg_stat_statements` + table metadata (also supports `snowflake` & `bigquery`) |
| `costgraft open-pr` | Previews (`--execute` to run `gh pr create`) an automated FinOps fix PR |
| `costgraft serve` | Launches the interactive FinOps web dashboard & REST API |

### Live Postgres Demo (Docker)
```bash
docker compose up -d
costgraft pull postgres --dsn "postgresql://costgraft:costgraft_dev@localhost:5432/warehouse" --out-dir live_pg
costgraft analyze --catalog live_pg/table_catalog.json --query-log live_pg/query_history.jsonl --no-benchmark
```

---

## Running Tests

```bash
pytest -v
```

---

## Roadmap

### Shipped
- [x] Multi-dialect query log ingestion (`DuckDB`, `Snowflake`, `BigQuery`, `Postgres`) & dbt project loader
- [x] `sqlglot` AST anti-pattern profiler (`LP001`–`LP015`) & column-level lineage attribution
- [x] Transitive zombie table & dead mart subgraph detection
- [x] Real DuckDB `EXPLAIN (ANALYZE, FORMAT JSON)` & 3M-row Parquet clustering benchmark
- [x] Live read-only warehouse pullers (`costgraft pull postgres|snowflake|bigquery`) + Docker Postgres demo
- [x] CI / pre-commit SQL gate (`costgraft check`) & automated GitHub PR bot (`costgraft open-pr`)

### Up Next (Contributions Welcome!)
- [ ] Slack / Microsoft Teams weekly FinOps digest webhook
- [ ] Additional `sqlglot` AST rules (`LP016` regex in `WHERE`, `SELECT` inside `HAVING`, unnecessary `DISTINCT` after `GROUP BY`)
- [ ] Trino / Presto & Redshift `STL_QUERY` log adapters
- [ ] Apache Iceberg / Delta Lake snapshot expiration & compaction patch generator

