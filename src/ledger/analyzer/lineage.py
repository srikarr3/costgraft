"""Column-level and table-level lineage + cost attribution graph builder using sqlglot."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from sqlglot import exp
from sqlglot.lineage import lineage as sqlglot_lineage

from ledger.analyzer.ast_rules import extract_referenced_tables, extract_target_table, parse_sql_safe
from ledger.ingest.dbt_loader import DbtModelSpec
from ledger.models import (
    ColumnLineageEdge,
    QueryEvent,
    RoleType,
    TableLineageEdge,
    TableMetadata,
)


def build_sqlglot_schema(catalog_map: dict[str, TableMetadata]) -> dict[str, dict[str, dict[str, str]]]:
    """Convert TableMetadata catalog into sqlglot nested {schema: {table: {col: type}}} dict."""
    schema: dict[str, dict[str, dict[str, str]]] = defaultdict(dict)
    for canonical, meta in catalog_map.items():
        if "." in canonical:
            db, tbl = canonical.split(".", 1)
        else:
            db, tbl = "analytics", canonical
        col_dict = {c.name: c.data_type for c in meta.columns} or {"_row": "VARCHAR"}
        schema[db][tbl] = col_dict
    return {k: dict(v) for k, v in schema.items()}


def _classify_transform(node_walk: list[Any]) -> str:
    expr_names: set[str] = set()
    for w in node_walk:
        if w.expression is not None and hasattr(w.expression, "walk"):
            for sub in w.expression.walk():
                expr_names.add(type(sub).__name__)
        else:
            expr_names.add(type(w.expression).__name__)
    if any(n in expr_names for n in ("Sum", "Count", "Avg", "Min", "Max", "CountIf")):
        return "aggregate"
    if any(n in expr_names for n in ("Add", "Sub", "Mul", "Div", "Case", "Coalesce", "Cast")):
        return "expression"
    return "direct"


def extract_model_column_lineage(
    target_table: str,
    sql: str,
    sqlglot_schema: dict[str, dict[str, dict[str, str]]],
    dialect: str = "duckdb",
) -> list[ColumnLineageEdge]:
    """Trace every projected output column of a model SQL back to source table.column."""
    tree = parse_sql_safe(sql, dialect)
    if tree is None:
        return []

    # Unwrap CREATE TABLE ... AS SELECT
    select_tree = tree.expression if isinstance(tree, exp.Create) and tree.expression else tree
    if not isinstance(select_tree, exp.Select):
        select_tree = select_tree.find(exp.Select)
    if select_tree is None:
        return []

    output_cols: list[str] = []
    for proj in select_tree.expressions:
        if isinstance(proj, exp.Alias):
            output_cols.append(proj.alias)
        elif isinstance(proj, exp.Column):
            output_cols.append(proj.name)

    edges: list[ColumnLineageEdge] = []
    seen: set[tuple[str, str, str, str]] = set()
    for out_col in output_cols:
        try:
            root = sqlglot_lineage(out_col, select_tree, schema=sqlglot_schema, dialect=dialect)
            walked = list(root.walk())
            kind = _classify_transform(walked)
            for node in walked:
                if isinstance(node.expression, exp.Table):
                    tbl = node.expression
                    src_tbl = f"{tbl.db}.{tbl.name}".lower() if tbl.db else f"analytics.{tbl.name}".lower()
                    src_col = node.name.split(".")[-1].lower()
                    key = (src_tbl, src_col, target_table.lower(), out_col.lower())
                    if key not in seen:
                        seen.add(key)
                        edges.append(
                            ColumnLineageEdge(
                                source_table=src_tbl,
                                source_column=src_col,
                                target_table=target_table.lower(),
                                target_column=out_col.lower(),
                                transform_kind=kind,
                            )
                        )
        except Exception:
            continue
    return edges


def build_lineage_graph(
    catalog_map: dict[str, TableMetadata],
    dbt_models: dict[str, DbtModelSpec],
    events: list[QueryEvent],
) -> tuple[list[TableLineageEdge], list[ColumnLineageEdge]]:
    """Construct table-level and column-level lineage graphs from dbt models and query logs."""
    catalog_names = set(catalog_map.keys())
    sg_schema = build_sqlglot_schema(catalog_map)

    table_edges_map: dict[tuple[str, str, str], int] = defaultdict(int)
    col_edges: list[ColumnLineageEdge] = []
    seen_col_keys: set[tuple[str, str, str, str]] = set()

    # 1. Static dbt model lineage (authoritative model-to-model DAG + column lineage)
    for canonical, spec in dbt_models.items():
        upstream_tables = extract_referenced_tables(spec.resolved_sql, dialect="duckdb", catalog_names=catalog_names)
        for up in upstream_tables:
            table_edges_map[(up, canonical.lower(), "model_dependency")] += 0

        for edge in extract_model_column_lineage(canonical, spec.resolved_sql, sg_schema, dialect="duckdb"):
            key = (edge.source_table, edge.source_column, edge.target_table, edge.target_column)
            if key not in seen_col_keys:
                seen_col_keys.add(key)
                col_edges.append(edge)

    # 2. Dynamic query-log lineage & bytes flowed
    for ev in events:
        refs = ev.referenced_tables or extract_referenced_tables(ev.sql, ev.dialect, catalog_names)
        if ev.role_type == RoleType.PRODUCER:
            tgt = (ev.target_table or extract_target_table(ev.sql, ev.dialect, catalog_names) or "").lower()
            if tgt:
                for src in refs:
                    if src != tgt:
                        table_edges_map[(src, tgt, "model_dependency")] += ev.bytes_scanned
        elif ev.role_type in (RoleType.BI_CONSUMER, RoleType.ANALYST):
            consumer_node = f"consumer:{ev.user_name.lower()}"
            for src in refs:
                table_edges_map[(src, consumer_node, "query_read")] += ev.bytes_scanned

    table_edges = [
        TableLineageEdge(
            source_table=src,
            target_table=tgt,
            edge_type=etype,
            bytes_flowed=b_flow,
        )
        for (src, tgt, etype), b_flow in sorted(table_edges_map.items())
    ]
    return table_edges, col_edges
