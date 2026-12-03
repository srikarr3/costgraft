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

CostGraft already ships rules `LP001` through `LP015` (see [04. Rules Reference](04-sql-ast-rules-reference.md)). Let's add a new rule **`LP016_REGEX_IN_WHERE`**: running `REGEXP_LIKE` / `RLIKE` inside `WHERE` forces full-row regex evaluation on every scan instead of cheaper prefix filters.

1. Open `src/ledger/analyzer/ast_rules.py` and find `analyze_query_ast(...)`.
2. Add this AST check using `sqlglot.exp.RegexpLike`:

```python
    # LP016: Regex matching in WHERE forces expensive per-row regex evaluation
    for where in tree.find_all(exp.Where):
        rx = where.find(exp.RegexpLike)
        if rx is not None:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP016_REGEX_IN_WHERE",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="Regex predicate in WHERE bypasses zone maps",
                    description="Regex evaluation in WHERE scans every row and prevents prefix pruning.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.3),
                    monthly_cost_impact_usd=round(base_cost * 0.3, 4),
                    original_snippet=rx.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Replace with `STARTS_WITH` / `LIKE 'prefix%'` or pre-compute a boolean flag in staging.",
                )
            )
            break
```

3. Add a unit test in `tests/test_ast_and_lineage.py`:

```python
def test_regex_in_where() -> None:
    cat = _catalog()
    sql = "SELECT order_id FROM analytics.fct_orders WHERE REGEXP_LIKE(tenant_id, '^tenant_[0-9]+$')"
    findings = analyze_query_ast(_ev(sql), cat)
    assert any(f.rule_id == "LP016_REGEX_IN_WHERE" for f in findings)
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
