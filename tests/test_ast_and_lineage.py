"""Tests for sqlglot AST anti-pattern rules and column-level lineage."""

from datetime import datetime, timezone

from ledger.analyzer.ast_rules import analyze_query_ast, extract_predicates, extract_referenced_tables
from ledger.analyzer.lineage import build_sqlglot_schema, extract_model_column_lineage
from ledger.models import ColumnInfo, QueryEvent, RoleType, TableMetadata


def _catalog() -> dict[str, TableMetadata]:
    return {
        "analytics.fct_orders": TableMetadata(
            table_name="analytics.fct_orders",
            layer="mart",
            row_count=200_000,
            size_bytes=50 * 1024**3,
            columns=[
                ColumnInfo(name="order_id", data_type="BIGINT", distinct_count=200_000),
                ColumnInfo(name="order_date", data_type="DATE", distinct_count=180),
                ColumnInfo(name="tenant_id", data_type="VARCHAR", distinct_count=50),
                ColumnInfo(name="amount_usd", data_type="DOUBLE", distinct_count=12_000),
            ],
        ),
        "analytics.dim_customers": TableMetadata(
            table_name="analytics.dim_customers",
            layer="mart",
            row_count=20_000,
            size_bytes=2 * 1024**3,
            columns=[
                ColumnInfo(name="customer_id", data_type="BIGINT", distinct_count=20_000),
                ColumnInfo(name="email", data_type="VARCHAR", distinct_count=20_000),
            ],
        ),
    }


def _ev(sql: str, role: RoleType = RoleType.ANALYST) -> QueryEvent:
    return QueryEvent(
        query_id="q_test",
        dialect="snowflake",
        sql=sql,
        user_name="analyst_1",
        role_type=role,
        timestamp=datetime(2026, 12, 1, tzinfo=timezone.utc),
        execution_time_ms=12_000,
        bytes_scanned=80 * 1024**3,
        estimated_cost_usd=1.5,
    )


def test_select_star_and_count_star() -> None:
    cat = _catalog()
    star_findings = analyze_query_ast(_ev("SELECT * FROM analytics.fct_orders WHERE tenant_id = 't1'"), cat)
    assert any(f.rule_id == "LP001_SELECT_STAR" for f in star_findings)

    count_findings = analyze_query_ast(_ev("SELECT COUNT(*) FROM analytics.fct_orders WHERE tenant_id = 't1'"), cat)
    assert not any(f.rule_id == "LP001_SELECT_STAR" for f in count_findings)


def test_non_sargable_year_rewrite() -> None:
    cat = _catalog()
    ev = _ev("SELECT order_id FROM analytics.fct_orders WHERE YEAR(order_date) = 2026 AND tenant_id = 't1'")
    findings = analyze_query_ast(ev, cat)
    ns = [f for f in findings if f.rule_id == "LP002_NON_SARGABLE_PREDICATE"]
    assert len(ns) == 1
    assert ns[0].column_name == "order_date"
    assert "DATE '2026-01-01'" in (ns[0].suggested_rewrite or "")
    assert "DATE '2027-01-01'" in (ns[0].suggested_rewrite or "")

    preds = extract_predicates(ev, cat)
    by_col = {p.column_name: p for p in preds}
    assert by_col["order_date"].sargable is False
    assert by_col["tenant_id"].sargable is True


def test_cross_join_cte_orderby_and_wildcard() -> None:
    cat = _catalog()
    sql = (
        "WITH s AS (SELECT order_id FROM analytics.fct_orders ORDER BY order_id) "
        "SELECT s.order_id FROM s CROSS JOIN analytics.dim_customers c "
        "WHERE c.email LIKE '%@gmail.com'"
    )
    findings = analyze_query_ast(_ev(sql), cat)
    rule_ids = {f.rule_id for f in findings}
    assert "LP004_CROSS_JOIN" in rule_ids
    assert "LP005_REDUNDANT_CTE_ORDER_BY" in rule_ids
    assert "LP006_LEADING_WILDCARD_LIKE" in rule_ids


def test_extract_referenced_tables_excludes_ctes() -> None:
    cat = _catalog()
    sql = "WITH base AS (SELECT * FROM analytics.fct_orders) SELECT * FROM base"
    refs = extract_referenced_tables(sql, "duckdb", set(cat.keys()))
    assert refs == ["analytics.fct_orders"]


def test_column_level_lineage() -> None:
    cat = _catalog()
    sg_schema = build_sqlglot_schema(cat)
    sql = """
    SELECT
        o.tenant_id,
        SUM(o.amount_usd) AS total_revenue
    FROM analytics.fct_orders o
    GROUP BY 1
    """
    edges = extract_model_column_lineage("analytics.mart_rev", sql, sg_schema, dialect="duckdb")
    pairs = {(e.source_table, e.source_column, e.target_column, e.transform_kind) for e in edges}
    assert ("analytics.fct_orders", "tenant_id", "tenant_id", "direct") in pairs
    assert ("analytics.fct_orders", "amount_usd", "total_revenue", "aggregate") in pairs


def test_union_without_all() -> None:
    cat = _catalog()
    sql = "SELECT order_id FROM analytics.fct_orders UNION SELECT order_id FROM analytics.fct_orders"
    findings = analyze_query_ast(_ev(sql), cat)
    assert any(f.rule_id == "LP007_UNION_WITHOUT_ALL" for f in findings)


def test_rules_lp008_through_lp015() -> None:
    cat = _catalog()

    # LP008: top-level ORDER BY without LIMIT
    f8 = analyze_query_ast(_ev("SELECT order_id FROM analytics.fct_orders WHERE tenant_id = 't1' ORDER BY order_id"), cat)
    assert any(f.rule_id == "LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT" for f in f8)

    # LP009: SELECT DISTINCT * triggers, single-col DISTINCT does not
    f9 = analyze_query_ast(_ev("SELECT DISTINCT * FROM analytics.fct_orders WHERE tenant_id = 't1'"), cat)
    assert any(f.rule_id == "LP009_SELECT_DISTINCT_STAR" for f in f9)
    f9_clean = analyze_query_ast(_ev("SELECT DISTINCT tenant_id FROM analytics.fct_orders WHERE order_date = DATE '2026-01-01'"), cat)
    assert not any(f.rule_id == "LP009_SELECT_DISTINCT_STAR" for f in f9_clean)

    # LP010: NOT IN (SELECT ...)
    f10 = analyze_query_ast(
        _ev("SELECT order_id FROM analytics.fct_orders WHERE order_id NOT IN (SELECT customer_id FROM analytics.dim_customers)"),
        cat,
    )
    assert any(f.rule_id == "LP010_NOT_IN_SUBQUERY" for f in f10)

    # LP011 & LP012: CAST on join key + OR in ON
    f11_12 = analyze_query_ast(
        _ev(
            "SELECT o.order_id FROM analytics.fct_orders o "
            "JOIN analytics.dim_customers c ON CAST(o.order_id AS VARCHAR) = c.email OR o.tenant_id = c.email"
        ),
        cat,
    )
    ids_11_12 = {f.rule_id for f in f11_12}
    assert "LP011_JOIN_KEY_CAST_OR_FUNCTION" in ids_11_12
    assert "LP012_OR_IN_JOIN_CONDITION" in ids_11_12

    # LP013: scalar subquery in SELECT projection
    f13 = analyze_query_ast(
        _ev(
            "SELECT o.order_id, (SELECT MAX(c.email) FROM analytics.dim_customers c WHERE c.customer_id = o.order_id) AS m "
            "FROM analytics.fct_orders o"
        ),
        cat,
    )
    assert any(f.rule_id == "LP013_CORRELATED_SCALAR_SUBQUERY" for f in f13)

    # LP014: multiple COUNT(DISTINCT ...)
    f14 = analyze_query_ast(
        _ev("SELECT COUNT(DISTINCT order_id), COUNT(DISTINCT tenant_id) FROM analytics.fct_orders WHERE order_date = DATE '2026-01-01'"),
        cat,
    )
    assert any(f.rule_id == "LP014_MULTI_COUNT_DISTINCT" for f in f14)

    # LP015: repeated physical table scan without CTE triggers; WITH CTE does not
    f15 = analyze_query_ast(
        _ev(
            "SELECT a.order_id FROM analytics.fct_orders a "
            "JOIN analytics.fct_orders b ON a.order_id = b.order_id WHERE a.tenant_id = 't1'"
        ),
        cat,
    )
    assert any(f.rule_id == "LP015_REPEATED_TABLE_SCAN" for f in f15)
    f15_cte = analyze_query_ast(
        _ev(
            "WITH base AS (SELECT order_id FROM analytics.fct_orders WHERE tenant_id = 't1') "
            "SELECT a.order_id FROM base a JOIN base b ON a.order_id = b.order_id"
        ),
        cat,
    )
    assert not any(f.rule_id == "LP015_REPEATED_TABLE_SCAN" for f in f15_cte)
