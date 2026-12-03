# Contributing to CostGraft

Welcome! Whether this is your **first open-source PR** or you're a seasoned data engineer, we'd love to learn and build together.

## 1. Local Dev Setup

```bash
git clone https://github.com/srikarr3/costgraft.git
cd costgraft

# Using uv (recommended) or python -m venv
uv venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
uv pip install -e ".[dev]"

# Verify everything works
pytest -v
costgraft init-demo
costgraft analyze
```

## 2. How to Make a Change

1. Create a new branch: `git checkout -b feat/your-change`
2. Write small, focused code with type hints and a concise docstring on new functions.
3. Add or update unit tests in `tests/`.
4. Run `pytest -v` and verify the E2E CLI still runs cleanly.
5. Open a Pull Request using the PR template!

## 3. Beginner-Friendly "Good First Issues"

If you're learning Data Engineering and want something concrete to build:
- **New SQL AST Rule:** Add a rule in `src/ledger/analyzer/ast_rules.py` (e.g., `LP016` flagging regex predicates in `WHERE`, unnecessary `DISTINCT` after `GROUP BY`, or `HAVING` filters on non-aggregates). See [docs/03-hands-on-lab.md](docs/03-hands-on-lab.md) and [docs/04-sql-ast-rules-reference.md](docs/04-sql-ast-rules-reference.md)!
- **New Log Adapter:** Add a collector in `src/ledger/ingest/collectors.py` (e.g., Redshift `STL_QUERY`, Trino/Presto event logs, or Spark History JSON).
- **Slack / Teams Summary Formatter:** Format `FinOpsReport` into a clean Slack Block Kit JSON payload.
- **More Unit Tests:** Add edge-case SQL queries (window functions, nested CTEs, `MERGE INTO`) to `tests/test_ast_and_lineage.py`.
