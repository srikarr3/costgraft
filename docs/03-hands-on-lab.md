# 03. Hands-On Lab: Learn by Running & Extending CostGraft

This 15-minute lab walks you through running CostGraft end-to-end, inspecting real outputs, and writing your first `sqlglot` AST rule.

---

## Lab 1: Run the Full FinOps Pipeline Locally

1. **Install in a virtual environment:**
   ```bash
   # Windows PowerShell
   uv venv .venv
   uv pip install -e ".[dev]" --python .venv/Scripts/python.exe

   # macOS / Linux
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -e ".[dev]"
   ```

2. **Generate the DuckDB + Parquet warehouse & 30-day workload:**
   ```bash
   costgraft init-demo
   ```
   Take a peek inside `demo_workspace/`:
   - `lake/` contains real unpartitioned `.parquet` files.
   - `dbt_project/models/` contains real dbt SQL models (including intentional zombies and unpartitioned fact tables).
   - `duckdb_profiles/` contains real JSON query execution profiles captured from DuckDB.

3. **Run the analyzer & Parquet benchmarks:**
   ```bash
   costgraft analyze
   ```

4. **Explore the interactive dashboard:**
   ```bash
   costgraft serve
   ```
   Open `http://127.0.0.1:8787` in your browser (or open `demo_workspace/finops_out/ledger_report.html` directly):
   - On the **Lineage & Zombies** tab, click `staging.stg_legacy_clicks` (highlighted in red) and notice why it was flagged even though `mart_legacy_cohort_2024` reads it!
   - On the **Partitioning & Benchmarks** tab, check how sorting by `(tenant_id, order_date)` pruned **>90%** of Parquet row groups.
   - On the **PR Patches** tab, inspect the exact unified diffs generated for dbt.

---

## Lab 2: Inspect a Generated PR Patch

Open `demo_workspace/finops_out/patches/` and look at a `ZMB-*.patch` and `PRT-*.patch` file. Notice how CostGraft doesn't just complain—it produces a diff you can review or apply directly:

```bash
# Dry-run check or apply patches directly to demo_workspace/dbt_project:
costgraft analyze --apply
```

---

## Lab 3: Build Your Own `sqlglot` AST Rule (Starter Exercise)

Let's add rule **`LP007_UNION_WITHOUT_ALL`**: using `UNION` instead of `UNION ALL` forces the warehouse to deduplicate and sort all rows across the cluster even when duplicates aren't possible or desired.

1. Open `src/ledger/analyzer/ast_rules.py` and find `analyze_query_ast(...)`.
2. Add this AST check using `sqlglot.exp.Union`:

```python
    # LP007: UNION without ALL forces expensive distributed sort/distinct
    for union_node in tree.find_all(exp.Union):
        if union_node.args.get("distinct", True):
            findings.append(
                AntiPatternFinding(
                    rule_id="LP007_UNION_WITHOUT_ALL",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="UNION triggers unnecessary deduplication sort",
                    description="UNION performs a global distinct/sort; use UNION ALL if duplicates are impossible or unwanted.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.2),
                    monthly_cost_impact_usd=round(base_cost * 0.2, 4),
                    original_snippet=union_node.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Replace UNION with UNION ALL unless exact deduplication is required.",
                )
            )
            break
```

3. Add a unit test in `tests/test_ast_and_lineage.py`:

```python
def test_union_without_all() -> None:
    cat = _catalog()
    sql = "SELECT order_id FROM analytics.fct_orders UNION SELECT order_id FROM analytics.fct_orders"
    findings = analyze_query_ast(_ev(sql), cat)
    assert any(f.rule_id == "LP007_UNION_WITHOUT_ALL" for f in findings)
```

4. Run `pytest -v` to watch your new rule pass!

---

## Lab 4: Try the Snowflake CSV Adapter

CostGraft isn't tied to DuckDB—you can feed it Snowflake `QUERY_HISTORY` CSVs too:

```bash
costgraft analyze \
  --query-log demo_workspace/snowflake_query_history.csv \
  --format snowflake \
  --out-dir demo_workspace/finops_sf
```

Want to contribute your rule or a new warehouse adapter? Check [CONTRIBUTING.md](../CONTRIBUTING.md)!
