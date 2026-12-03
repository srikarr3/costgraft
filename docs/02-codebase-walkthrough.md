# 02. Codebase Walkthrough

This guide maps every directory in `src/ledger/` so you can trace how data flows from raw query logs to PR patches and interactive dashboards.

---

## High-Level Data Flow

```text
  [1. Ingest]                  [2. Analyze]                  [3. Detect & Prove]             [4. Output]
  collectors.py     ───▶   ast_rules.py (sqlglot)   ───▶   zombies.py (DAG BFS)     ───▶   patches/generator.py
  dbt_loader.py            lineage.py (col graph)          partitioning.py (score)         report/html_report.py
  demo_warehouse.py                                        benchmark.py (Parquet)          api/app.py & cli.py
```

Everything is orchestrated in one readable function: `run_analysis_pipeline(...)` inside `src/ledger/pipeline.py`.

---

## Folder-by-Folder Tour

### 1. `src/ledger/models.py` — The Shared Contract
Every stage passes strongly-typed **Pydantic v2** models:
- `TableMetadata` — table size, row count, columns, distinct counts, partition/cluster keys, dbt schedule.
- `QueryEvent` — normalized query record (whether it came from DuckDB, Snowflake, BigQuery, or Postgres).
- `AntiPatternFinding` — AST violation with estimated wasted bytes, monthly dollar impact, and rewrite suggestion.
- `ColumnLineageEdge` / `TableLineageNode` — graph edges & per-table spend/usage attribution.
- `PartitionRecommendation` & `BenchmarkResult` — predicate evidence + before/after Parquet pruning numbers.
- `PatchProposal` & `FinOpsReport` — unified diffs and full report payload.

### 2. `src/ledger/ingest/` — Input Adapters & Demo Generator
- **`collectors.py`**: Converts 4 real warehouse log formats (`DuckDB JSON`, `Snowflake QUERY_HISTORY`, `BigQuery INFORMATION_SCHEMA.JOBS`, `Postgres pg_stat_statements`) into `QueryEvent` objects and classifies who ran each query (`producer`, `bi_consumer`, or `analyst`).
- **`dbt_loader.py`**: Parses `models/**/*.sql` and `schedules.yml`, extracting `{{ config(...) }}`, `{{ ref(...) }}`, and `{{ source(...) }}` without needing a live dbt installation.
- **`demo_warehouse.py`**: Uses DuckDB to generate realistic raw & mart Parquet tables, runs real profiled queries, and writes realistic 30-day query history logs.

### 3. `src/ledger/analyzer/` — `sqlglot` AST & Lineage Brain
- **`ast_rules.py`**: Parses SQL strings into ASTs with `sqlglot.parse_one(...)`. Why ASTs instead of regex? Because regex fails on nested CTEs, comments, aliases, and multi-dialect SQL (`Snowflake` vs `BigQuery` vs `DuckDB`). Also extracts `WHERE` predicates (`extract_predicates`) and `CREATE TABLE AS` targets (`extract_target_table`).
- **`lineage.py`**: Calls `sqlglot.lineage.lineage(...)` on every projected column of every dbt model to map `(source_table, source_column) -> (target_table, target_column, transform_kind)`.

### 4. `src/ledger/detectors/` — Cost & Layout Optimizers
- **`zombies.py`**: Runs BFS over downstream model dependencies to distinguish truly active upstream staging tables from **transitive zombies**.
- **`partitioning.py`**: Aggregates `WHERE` predicate frequency × `bytes_scanned` and checks column cardinality (`distinct_count`) to recommend `PARTITION BY` (dates/low-cardinality) vs `CLUSTER BY` (tenant/customer keys).
- **`benchmark.py`**: Takes top unoptimized Parquet files from `demo_workspace/lake/`, rewrites them sorted/clustered via DuckDB `COPY ... (FORMAT PARQUET)`, and uses `pyarrow.parquet.ParquetFile` statistics to verify exact row-group pruning and median query latency.

### 5. `src/ledger/patches/` — Automated PR Diffs
- **`generator.py`**: Uses Python's `difflib.unified_diff` to produce ready-to-apply `.patch` files:
  - `ZMB-*.patch` & `SCH-*.patch` to disable zombie dbt models and unschedule them.
  - `PRT-*.patch` to add `partition_by` and `cluster_by` to live dbt models.
  - `SQL-*.patch` with concrete query rewrites.

### 6. `src/ledger/report/`, `src/ledger/api/`, & `src/ledger/cli.py`
- **`html_report.py`**: Generates a self-contained interactive HTML dashboard (`ledger_report.html`) with an SVG lineage graph, filterable anti-patterns, and copyable diffs—plus `ledger_report.md`.
- **`app.py`**: FastAPI server (`costgraft serve`) exposing `/` and JSON endpoints (`/api/report`, `/api/zombies`, `/api/patches`).
- **`cli.py`**: Typer + Rich command-line entry point (`costgraft init-demo`, `costgraft analyze`, `costgraft serve`).

---

## Next Step

Ready to get your hands dirty? Follow [03. Hands-On Lab](03-hands-on-lab.md) to run the demo and write your own SQL anti-pattern rule!
