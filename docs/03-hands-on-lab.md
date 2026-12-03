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

CostGraft already ships rules `LP001` through `LP007`. Let's add a new rule **`LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT`**: sorting millions of rows in a warehouse query (`ORDER BY` at the top level) without a `LIMIT` forces all data onto a single coordinator node!

1. Open `src/ledger/analyzer/ast_rules.py` and find `analyze_query_ast(...)`.
2. Add this AST check using `sqlglot.exp.Select`:

```python
    # LP008: Top-level ORDER BY without LIMIT forces single-node final sort
    if isinstance(tree, exp.Select) and tree.args.get("order") is not None and tree.args.get("limit") is None:
        findings.append(
            AntiPatternFinding(
                rule_id="LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT",
                severity=Severity.LOW,
                query_id=event.query_id,
                user_name=event.user_name,
                table_name=primary_table,
                title="Top-level ORDER BY without LIMIT",
                description="Sorting an entire result set without LIMIT bottlenecks the warehouse coordinator.",
                wasted_bytes_est=int(event.bytes_scanned * 0.1),
                monthly_cost_impact_usd=round(base_cost * 0.1, 4),
                original_snippet=tree.sql(dialect=event.dialect)[:180],
                suggested_rewrite="Add a LIMIT or let the BI tool sort the aggregated output.",
            )
        )
```

3. Add a unit test in `tests/test_ast_and_lineage.py`:

```python
def test_top_level_order_without_limit() -> None:
    cat = _catalog()
    sql = "SELECT order_id, amount_usd FROM analytics.fct_orders WHERE tenant_id = 't1' ORDER BY amount_usd DESC"
    findings = analyze_query_ast(_ev(sql), cat)
    assert any(f.rule_id == "LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT" for f in findings)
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
