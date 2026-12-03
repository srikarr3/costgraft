# CostGraft — Warehouse FinOps, Lineage & SQL Anti-Pattern Profiler

> **"Dead Mart & Cost Killer"**: Parse SQL ASTs with `sqlglot`, trace column-level lineage & cost attribution, detect transitive zombie tables and partition-pruning failures, verify fixes with real DuckDB + Parquet row-group benchmarks, and generate automated PR patches.

[![CI](https://github.com/srikarr3/costgraft/actions/workflows/ci.yml/badge.svg)](https://github.com/srikarr3/costgraft/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)

---

## Why This Exists (In Plain English)

Data teams silently burn thousands of dollars per month on three preventable mistakes:
1. **Zombie Marts:** dbt/Airflow models rebuilt every day or hour that **nobody queries** (including upstream staging tables whose only reader is another dead mart).
2. **Partition-Pruning Failures:** Filtering large tables with `WHERE YEAR(order_date) = 2026` or missing `PARTITION BY` / `CLUSTER BY` keys, forcing 100% full-table scans.
3. **Costly SQL Anti-Patterns:** `SELECT *` on wide columnar tables, accidental `CROSS JOIN`s, leading wildcards (`LIKE '%@gmail.com'`), and redundant `ORDER BY` inside CTEs.

**CostGraft** connects query logs + dbt metadata into one lineage-aware cost graph—and generates reviewable `.patch` diffs to fix them.

---

## Learn Along With Me (First-Timer Guides)

New to Data Engineering, `sqlglot`, or Parquet internals? Start here:
1. **[01. Warehouse FinOps Concepts for Beginners](docs/01-finops-concepts-for-beginners.md)** — Why `SELECT *`, `YEAR(date)`, unsorted Parquet row groups, and transitive zombies waste money.
2. **[02. Codebase Walkthrough](docs/02-codebase-walkthrough.md)** — Guided tour of every folder in `src/ledger/` and how `pipeline.py` connects them.
3. **[03. Hands-On Lab (15 Minutes)](docs/03-hands-on-lab.md)** — Run the demo, inspect the lineage graph & `.patch` diffs, and write your own `sqlglot` AST rule.
4. **[Contributing Guide](CONTRIBUTING.md)** — Good first issues & how to open your first PR.

---

## Architecture

```text
  Warehouse Logs & Metadata               sqlglot AST & Lineage                 Actionable Outputs
┌───────────────────────────┐         ┌───────────────────────────┐       ┌─────────────────────────────┐
│ • DuckDB JSON Profiles    │         │ • AST Anti-Pattern Rules  │       │ • Unified Diff PR Patches   │
│ • Snowflake QUERY_HISTORY │────────▶│ • Column-Level Lineage    │──────▶│   (dbt config & SQL fixes)  │
│ • BigQuery JOBS Schema    │         │ • Transitive Zombie BFS   │       │ • Real Parquet Benchmarks   │
│ • Postgres pg_stat_stmts  │         │ • Partition/Cluster Score │       │ • Interactive HTML / FastAPI│
│ • dbt Models & Schedules  │         │                           │       │ • Markdown & JSON Reports   │
└───────────────────────────┘         └───────────────────────────┘       └─────────────────────────────┘
```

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

*(Note: Both `costgraft` and `ledger` CLI entrypoints are installed. The demo generator creates real DuckDB/Parquet files and real DuckDB execution profiles alongside a simulated 30-day multi-user workload log; you can also feed your own Snowflake, BigQuery, or Postgres logs via `--format`.)*

---

## Sample Output (Verified Demo Run)

```text
┌──────────────────────── Ledger FinOps Audit Summary ────────────────────────┐
│ Monthly Spend: $925.60/mo  |  Estimated Savings: $192.24/mo (20.8%)         │
│ Zombies: 3 ($67.89/mo)  |  Partition Issues: 3 ($94.79/mo)  |  SQL          │
│ Anti-Patterns: 11  |  Patches: 8                                            │
└─────────────────────────────────────────────────────────────────────────────┘

Real DuckDB + Parquet Before/After Benchmarks:
- analytics.fct_orders       → 93.3% row-group pruning (28/30 row groups pruned)
- analytics.fct_events_daily → 95.5% row-group pruning (21/22 row groups pruned)
```

Outputs generated in `demo_workspace/finops_out/`:
- `ledger_report.html` — Self-contained interactive FinOps dashboard with clickable SVG lineage graph
- `ledger_report.md` / `ledger_report.json` — Markdown & machine-readable reports
- `patches/*.patch` — Unified diffs for dbt model deprecation, `schedules.yml`, `partition_by`/`cluster_by`, and SQL rewrites

---

## Running Tests

```bash
pytest -v
```

## Roadmap

- [ ] Live warehouse connectors (`snowflake-connector-python`, `google-cloud-bigquery`)
- [ ] Additional `sqlglot` AST rules (`UNION` vs `UNION ALL`, `SELECT DISTINCT *`, implicit casts on join keys)
- [ ] Slack / Microsoft Teams FinOps digest alerts
- [ ] Automated GitHub PR creation via `gh` CLI
