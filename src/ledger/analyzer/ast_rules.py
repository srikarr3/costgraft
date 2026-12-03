"""sqlglot-based SQL AST anti-pattern detector & predicate extractor."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Iterable

import sqlglot
from sqlglot import exp

from ledger.models import AntiPatternFinding, QueryEvent, RoleType, Severity, TableMetadata


@dataclass
class ExtractedPredicate:
    table_name: str
    column_name: str
    operator: str
    sargable: bool
    query_id: str
    bytes_scanned: int
    execution_time_ms: float


def parse_sql_safe(sql: str, dialect: str = "duckdb") -> exp.Expression | None:
    """Parse SQL with the requested dialect, falling back to generic SQL."""
    for read_dialect in (dialect, "snowflake", "bigquery", "postgres", None):
        try:
            return sqlglot.parse_one(sql, read=read_dialect)
        except Exception:
            continue
    return None


def _canonical_table(tbl: exp.Table, default_schema: str = "analytics") -> str:
    parts = [p for p in (tbl.catalog, tbl.db, tbl.name) if p]
    if len(parts) == 1:
        return f"{default_schema}.{parts[0]}".lower()
    if len(parts) >= 2:
        return f"{parts[-2]}.{parts[-1]}".lower()
    return tbl.name.lower()


def _resolve_table_aliases(tree: exp.Expression, catalog_names: set[str]) -> dict[str, str]:
    """Map alias/short table name -> canonical table name inside a query AST."""
    alias_map: dict[str, str] = {}
    cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE) if cte.alias_or_name}
    for tbl in tree.find_all(exp.Table):
        raw_name = tbl.name.lower()
        if not raw_name or raw_name in cte_names:
            continue
        canonical = _match_catalog_name(tbl, catalog_names)
        alias_map[raw_name] = canonical
        if tbl.alias:
            alias_map[tbl.alias.lower()] = canonical
        alias_map[canonical] = canonical
    return alias_map


def _match_catalog_name(tbl: exp.Table, catalog_names: set[str]) -> str:
    if tbl.db:
        candidate = f"{tbl.db}.{tbl.name}".lower()
        if candidate in catalog_names or not catalog_names:
            return candidate
    short = tbl.name.lower()
    for name in catalog_names:
        if name.endswith(f".{short}") or name == short:
            return name
    return f"analytics.{short}" if not tbl.db else f"{tbl.db}.{short}".lower()


def extract_referenced_tables(
    sql: str,
    dialect: str = "duckdb",
    catalog_names: set[str] | None = None,
) -> list[str]:
    """Extract canonical table names read by a SQL query (excluding CTE names)."""
    tree = parse_sql_safe(sql, dialect)
    if tree is None:
        return []
    known = catalog_names or set()
    cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE) if cte.alias_or_name}
    target_tbl = None
    if isinstance(tree, (exp.Create, exp.Insert)) and isinstance(tree.this, exp.Table):
        target_tbl = _match_catalog_name(tree.this, known)

    refs: list[str] = []
    seen: set[str] = set()
    for tbl in tree.find_all(exp.Table):
        # Skip the destination table of CTAS/INSERT itself
        if isinstance(tbl.parent, (exp.Create, exp.Insert)) and tbl.parent.this is tbl:
            continue
        if isinstance(tbl.parent, exp.Schema) and isinstance(tbl.parent.parent, (exp.Create, exp.Insert)):
            continue
        if not tbl.name or tbl.name.lower() in cte_names:
            continue
        canon = _match_catalog_name(tbl, known)
        if canon == target_tbl:
            continue
        if canon not in seen:
            seen.add(canon)
            refs.append(canon)
    return refs


def extract_target_table(
    sql: str,
    dialect: str = "duckdb",
    catalog_names: set[str] | None = None,
) -> str | None:
    """Extract destination table from CREATE TABLE AS / INSERT / MERGE statements."""
    tree = parse_sql_safe(sql, dialect)
    if tree is None:
        return None
    known = catalog_names or set()
    if isinstance(tree, (exp.Create, exp.Insert, exp.Merge)):
        target = tree.this
        if isinstance(target, exp.Schema):
            target = target.this
        if isinstance(target, exp.Table) and target.name:
            return _match_catalog_name(target, known)
    return None


def _resolve_column_table(
    col: exp.Column,
    alias_map: dict[str, str],
    catalog_map: dict[str, TableMetadata],
) -> str | None:
    if col.table:
        t = col.table.lower()
        if t in alias_map:
            return alias_map[t]
    col_lower = col.name.lower()
    # Try matching against referenced catalog tables' columns
    unique_tables = list(dict.fromkeys(alias_map.values()))
    matching = [
        t for t in unique_tables
        if t in catalog_map and any(c.name.lower() == col_lower for c in catalog_map[t].columns)
    ]
    if len(matching) == 1:
        return matching[0]
    if len(unique_tables) == 1:
        return unique_tables[0]
    return matching[0] if matching else None


def extract_predicates(
    event: QueryEvent,
    catalog_map: dict[str, TableMetadata],
) -> list[ExtractedPredicate]:
    """Extract WHERE and JOIN filter predicates with SARGability classification."""
    tree = parse_sql_safe(event.sql, event.dialect)
    if tree is None:
        return []
    catalog_names = set(catalog_map.keys())
    alias_map = _resolve_table_aliases(tree, catalog_names)
    if not alias_map:
        return []

    predicates: list[ExtractedPredicate] = []
    where_nodes = list(tree.find_all(exp.Where))
    for where in where_nodes:
        for node in where.find_all((exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between, exp.In, exp.Like, exp.ILike)):
            op_name = _operator_label(node)
            left = node.this
            if left is None:
                continue
            cols = list(left.find_all(exp.Column))
            if not cols:
                continue
            col = cols[0]
            tbl_name = _resolve_column_table(col, alias_map, catalog_map)
            if not tbl_name:
                continue

            is_sargable = isinstance(left, exp.Column)
            if isinstance(node, (exp.Like, exp.ILike)):
                pattern = node.expression
                if isinstance(pattern, exp.Literal) and pattern.is_string and pattern.this.startswith("%"):
                    is_sargable = False

            predicates.append(
                ExtractedPredicate(
                    table_name=tbl_name,
                    column_name=col.name.lower(),
                    operator=op_name,
                    sargable=is_sargable,
                    query_id=event.query_id,
                    bytes_scanned=event.bytes_scanned,
                    execution_time_ms=event.execution_time_ms,
                )
            )
    return predicates


def _operator_label(node: exp.Expression) -> str:
    mapping = {
        exp.EQ: "=",
        exp.NEQ: "!=",
        exp.GT: ">",
        exp.GTE: ">=",
        exp.LT: "<",
        exp.LTE: "<=",
        exp.Between: "BETWEEN",
        exp.In: "IN",
        exp.Like: "LIKE",
        exp.ILike: "ILIKE",
    }
    return mapping.get(type(node), type(node).__name__.upper())


def _is_count_star(star_node: exp.Star) -> bool:
    parent = star_node.parent
    return isinstance(parent, exp.Count)


def _suggest_non_sargable_rewrite(node: exp.Expression, col_sql: str) -> str | None:
    """Produce a concrete SARGable rewrite when YEAR(col)=Y or CAST(col AS VARCHAR) LIKE 'YYYY-MM%' is used."""
    left = node.this
    right = getattr(node, "expression", None)
    if isinstance(node, exp.EQ) and isinstance(left, exp.Year) and isinstance(right, exp.Literal) and right.is_int:
        year = int(right.this)
        return f"{col_sql} >= DATE '{year}-01-01' AND {col_sql} < DATE '{year + 1}-01-01'"
    if isinstance(node, exp.EQ) and isinstance(left, exp.Anonymous) and left.name.upper() == "YEAR":
        if isinstance(right, exp.Literal) and right.is_int:
            year = int(right.this)
            return f"{col_sql} >= DATE '{year}-01-01' AND {col_sql} < DATE '{year + 1}-01-01'"
    if isinstance(node, (exp.Like, exp.ILike)) and isinstance(left, exp.Cast) and isinstance(right, exp.Literal):
        pat = right.this
        m = re.match(r"^(\d{4})-(\d{2})%$", pat)
        if m:
            y, mo = int(m.group(1)), int(m.group(2))
            ny, nmo = (y + 1, 1) if mo == 12 else (y, mo + 1)
            return f"{col_sql} >= DATE '{y:04d}-{mo:02d}-01' AND {col_sql} < DATE '{ny:04d}-{nmo:02d}-01'"
    if isinstance(node, exp.EQ) and isinstance(left, exp.Date):
        return f"{col_sql} >= <start_ts> AND {col_sql} < <end_ts>"
    return None


def analyze_query_ast(
    event: QueryEvent,
    catalog_map: dict[str, TableMetadata],
) -> list[AntiPatternFinding]:
    """Inspect a single QueryEvent's SQL AST for FinOps and performance anti-patterns."""
    tree = parse_sql_safe(event.sql, event.dialect)
    if tree is None:
        return []

    findings: list[AntiPatternFinding] = []
    catalog_names = set(catalog_map.keys())
    alias_map = _resolve_table_aliases(tree, catalog_names)
    primary_table = next(iter(alias_map.values()), None)
    base_cost = event.estimated_cost_usd

    # LP001: SELECT * on wide/large tables (skip COUNT(*))
    for star in tree.find_all(exp.Star):
        if _is_count_star(star):
            continue
        # Only flag top-level or CTE SELECT *
        select_parent = star.find_ancestor(exp.Select)
        if select_parent is None:
            continue
        target_tbl = primary_table
        if isinstance(star.parent, exp.Column) and star.parent.table:
            target_tbl = alias_map.get(star.parent.table.lower(), primary_table)
        tbl_meta = catalog_map.get(target_tbl or "")
        col_list = [c.name for c in tbl_meta.columns[:4]] if tbl_meta and tbl_meta.columns else ["col_a", "col_b"]
        suggested = f"SELECT {', '.join(col_list)} /* + only needed columns */ FROM {target_tbl or '<table>'}"
        wasted_bytes = int(event.bytes_scanned * 0.55)
        findings.append(
            AntiPatternFinding(
                rule_id="LP001_SELECT_STAR",
                severity=Severity.HIGH,
                query_id=event.query_id,
                user_name=event.user_name,
                table_name=target_tbl,
                title="SELECT * forces full columnar read",
                description=(
                    "Reading every column in columnar Parquet/warehouse storage defeats column projection "
                    "and multiplies bytes scanned."
                ),
                wasted_bytes_est=wasted_bytes,
                monthly_cost_impact_usd=round(base_cost * 0.55, 4),
                original_snippet=select_parent.sql(dialect=event.dialect)[:180],
                suggested_rewrite=suggested,
            )
        )
        break  # One LP001 finding per query is enough

    # LP002: Non-SARGable WHERE predicates wrapping partition/filter columns in functions/casts
    for where in tree.find_all(exp.Where):
        for cmp_node in where.find_all((exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like, exp.ILike)):
            left = cmp_node.this
            if left is None or isinstance(left, exp.Column):
                continue
            cols = list(left.find_all(exp.Column))
            if not cols:
                continue
            col = cols[0]
            tbl_name = _resolve_column_table(col, alias_map, catalog_map)
            rewrite = _suggest_non_sargable_rewrite(cmp_node, col.sql())
            findings.append(
                AntiPatternFinding(
                    rule_id="LP002_NON_SARGABLE_PREDICATE",
                    severity=Severity.CRITICAL,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=tbl_name,
                    column_name=col.name.lower(),
                    title=f"Non-SARGable filter on '{col.name}' disables partition pruning",
                    description=(
                        f"Wrapping column `{col.name}` in `{type(left).__name__}` prevents min/max zone-map "
                        "and partition pruning, forcing a full scan."
                    ),
                    wasted_bytes_est=int(event.bytes_scanned * 0.8),
                    monthly_cost_impact_usd=round(base_cost * 0.8, 4),
                    original_snippet=cmp_node.sql(dialect=event.dialect)[:180],
                    suggested_rewrite=rewrite or f"Filter `{col.name}` directly with range bounds (>= and <).",
                )
            )

    # LP003: Unbounded full table scan (no WHERE and no LIMIT on consumer SELECT)
    if event.role_type != RoleType.PRODUCER and isinstance(tree, exp.Select):
        has_where = tree.args.get("where") is not None
        has_limit = tree.args.get("limit") is not None
        if not has_where and not has_limit and primary_table:
            tbl_meta = catalog_map.get(primary_table)
            is_large = (tbl_meta and (tbl_meta.size_bytes >= 5 * 1024**3 or tbl_meta.row_count >= 50_000)) or (
                event.bytes_scanned >= 5 * 1024**3
            )
            if is_large:
                findings.append(
                    AntiPatternFinding(
                        rule_id="LP003_UNBOUNDED_FULL_SCAN",
                        severity=Severity.HIGH,
                        query_id=event.query_id,
                        user_name=event.user_name,
                        table_name=primary_table,
                        title=f"Unbounded full scan on {primary_table}",
                        description="Consumer SELECT has no WHERE predicate and no LIMIT, scanning 100% of partitions.",
                        wasted_bytes_est=int(event.bytes_scanned * 0.75),
                        monthly_cost_impact_usd=round(base_cost * 0.75, 4),
                        original_snippet=tree.sql(dialect=event.dialect)[:180],
                        suggested_rewrite=f"Add a partition date filter (e.g. WHERE <date_col> >= CURRENT_DATE - INTERVAL '30' DAY).",
                    )
                )

    # LP004: Explicit CROSS JOIN or unpredicated join
    for join in tree.find_all(exp.Join):
        kind = (join.args.get("kind") or "").upper()
        has_on = join.args.get("on") is not None
        has_using = join.args.get("using") is not None
        if kind == "CROSS" or (not has_on and not has_using and kind in ("", "INNER")):
            join_tbl = join.this.sql() if join.this else "<table>"
            findings.append(
                AntiPatternFinding(
                    rule_id="LP004_CROSS_JOIN",
                    severity=Severity.CRITICAL,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="Cartesian / CROSS JOIN explosion",
                    description=(
                        f"Joining `{join_tbl}` without an ON/USING key triggers quadratic row multiplication "
                        "and massive memory/spill cost."
                    ),
                    wasted_bytes_est=int(event.bytes_scanned * 0.85),
                    monthly_cost_impact_usd=round(base_cost * 0.85, 4),
                    original_snippet=join.sql(dialect=event.dialect)[:180],
                    suggested_rewrite=f"Replace CROSS JOIN with INNER/LEFT JOIN ... ON <join_key>.",
                )
            )

    # LP005: Redundant ORDER BY inside CTE or subquery without LIMIT
    for container in list(tree.find_all(exp.CTE)) + list(tree.find_all(exp.Subquery)):
        inner_select = container.this if isinstance(container.this, exp.Select) else None
        if inner_select and inner_select.args.get("order") is not None and inner_select.args.get("limit") is None:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP005_REDUNDANT_CTE_ORDER_BY",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="Redundant ORDER BY inside CTE/subquery without LIMIT",
                    description="Sorting inside an intermediate CTE without LIMIT wastes distributed sort memory and CPU.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.15),
                    monthly_cost_impact_usd=round(base_cost * 0.15, 4),
                    original_snippet=inner_select.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Remove ORDER BY from the CTE and apply ORDER BY only in the final SELECT.",
                )
            )

    # LP006: Leading wildcard LIKE '%...'
    for like_node in tree.find_all((exp.Like, exp.ILike)):
        pat = like_node.expression
        if isinstance(pat, exp.Literal) and pat.is_string and pat.this.startswith("%"):
            cols = list(like_node.this.find_all(exp.Column)) if like_node.this else []
            col_name = cols[0].name.lower() if cols else None
            tbl_name = _resolve_column_table(cols[0], alias_map, catalog_map) if cols else primary_table
            findings.append(
                AntiPatternFinding(
                    rule_id="LP006_LEADING_WILDCARD_LIKE",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=tbl_name,
                    column_name=col_name,
                    title="Leading wildcard LIKE prevents prefix/zone-map pruning",
                    description=f"Pattern `{pat.this}` forces full string scan across every row.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.4),
                    monthly_cost_impact_usd=round(base_cost * 0.4, 4),
                    original_snippet=like_node.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Use equality on an extracted domain/prefix column or trigram/search index.",
                )
            )

    # LP007: UNION without ALL forces unnecessary distributed distinct/sort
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
                    description="UNION performs a global distinct/sort; use UNION ALL unless exact deduplication is required.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.2),
                    monthly_cost_impact_usd=round(base_cost * 0.2, 4),
                    original_snippet=union_node.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Replace UNION with UNION ALL if input sets are disjoint or duplicates are acceptable.",
                )
            )
            break

    # LP008: Top-level ORDER BY without LIMIT bottlenecks coordinator sort memory
    if isinstance(tree, exp.Select) and tree.args.get("order") is not None and tree.args.get("limit") is None:
        findings.append(
            AntiPatternFinding(
                rule_id="LP008_TOP_LEVEL_ORDER_WITHOUT_LIMIT",
                severity=Severity.LOW,
                query_id=event.query_id,
                user_name=event.user_name,
                table_name=primary_table,
                title="Top-level ORDER BY without LIMIT",
                description="Sorting an entire unbounded result set funnels all rows onto a single coordinator node.",
                wasted_bytes_est=int(event.bytes_scanned * 0.1),
                monthly_cost_impact_usd=round(base_cost * 0.1, 4),
                original_snippet=tree.sql(dialect=event.dialect)[:180],
                suggested_rewrite="Add a LIMIT clause or let downstream BI/consumers sort the aggregated dataset.",
            )
        )

    # LP009: SELECT DISTINCT * or wide SELECT DISTINCT (often masking broken joins)
    for sel in tree.find_all(exp.Select):
        if sel.args.get("distinct") is None:
            continue
        has_star = any(isinstance(e, exp.Star) for e in sel.expressions)
        if has_star or len(sel.expressions) >= 6:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP009_SELECT_DISTINCT_STAR",
                    severity=Severity.HIGH,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="Wide SELECT DISTINCT forces full-row hash/sort deduplication",
                    description=(
                        "Applying DISTINCT across `*` or 6+ columns shuffles wide rows across the cluster "
                        "and often hides an accidental fan-out join."
                    ),
                    wasted_bytes_est=int(event.bytes_scanned * 0.45),
                    monthly_cost_impact_usd=round(base_cost * 0.45, 4),
                    original_snippet=sel.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Project only unique key columns, fix the upstream join cardinality, or use GROUP BY / QUALIFY ROW_NUMBER().",
                )
            )
            break

    # LP010: NOT IN (SELECT ...) / != ALL (SELECT ...) NULL-trap + expensive anti-join
    not_in_nodes: list[exp.Expression] = [
        n for n in tree.find_all(exp.Not)
        if isinstance(n.this, exp.In) and n.this.args.get("query") is not None
    ]
    not_in_nodes.extend(
        neq for neq in tree.find_all(exp.NEQ)
        if isinstance(neq.expression, exp.All) and neq.expression.find(exp.Select) is not None
    )
    if not_in_nodes:
        first_node = not_in_nodes[0]
        findings.append(
            AntiPatternFinding(
                rule_id="LP010_NOT_IN_SUBQUERY",
                severity=Severity.HIGH,
                query_id=event.query_id,
                user_name=event.user_name,
                table_name=primary_table,
                title="NOT IN (SELECT ...) anti-pattern and NULL correctness hazard",
                description=(
                    "`NOT IN (SELECT ...)` returns 0 rows if the subquery emits any NULL, forcing engines "
                    "into slow null-aware anti-joins instead of hash anti-joins."
                ),
                wasted_bytes_est=int(event.bytes_scanned * 0.35),
                monthly_cost_impact_usd=round(base_cost * 0.35, 4),
                original_snippet=first_node.sql(dialect=event.dialect)[:180],
                suggested_rewrite="Rewrite with `WHERE NOT EXISTS (SELECT 1 FROM ... WHERE ...)` or `LEFT JOIN ... WHERE right.key IS NULL`.",
            )
        )

    # LP011 & LP012: Join-key anti-patterns (CAST/function on join key, or OR in ON clause)
    emitted_lp011 = False
    emitted_lp012 = False
    for join in tree.find_all(exp.Join):
        on_clause = join.args.get("on")
        if on_clause is None:
            continue
        if not emitted_lp012 and on_clause.find(exp.Or) is not None:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP012_OR_IN_JOIN_CONDITION",
                    severity=Severity.HIGH,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="OR predicate inside JOIN ON forces nested-loop join",
                    description="An `OR` condition in `JOIN ... ON` prevents distributed hash-join execution, triggering O(N*M) nested loops.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.7),
                    monthly_cost_impact_usd=round(base_cost * 0.7, 4),
                    original_snippet=join.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Split into two hash-joined branches combined with UNION ALL / UNION.",
                )
            )
            emitted_lp012 = True

        if not emitted_lp011:
            for eq in on_clause.find_all(exp.EQ):
                left_non_col = eq.this is not None and not isinstance(eq.this, exp.Column) and eq.this.find(exp.Column) is not None
                right_non_col = eq.expression is not None and not isinstance(eq.expression, exp.Column) and eq.expression.find(exp.Column) is not None
                if left_non_col or right_non_col:
                    col = (eq.this.find(exp.Column) if left_non_col else eq.expression.find(exp.Column))
                    findings.append(
                        AntiPatternFinding(
                            rule_id="LP011_JOIN_KEY_CAST_OR_FUNCTION",
                            severity=Severity.CRITICAL,
                            query_id=event.query_id,
                            user_name=event.user_name,
                            table_name=primary_table,
                            column_name=col.name.lower() if col else None,
                            title="Function or CAST on JOIN key disables hash/bloom pruning",
                            description="Wrapping join keys in CAST/LOWER/COALESCE defeats join-filter pushdown and bloom filters.",
                            wasted_bytes_est=int(event.bytes_scanned * 0.55),
                            monthly_cost_impact_usd=round(base_cost * 0.55, 4),
                            original_snippet=eq.sql(dialect=event.dialect)[:180],
                            suggested_rewrite="Normalize and cast join key types upstream in staging models so joins compare raw columns.",
                        )
                    )
                    emitted_lp011 = True
                    break

    # LP013: Scalar subquery inside SELECT projection (often correlated per-row execution)
    for sel in tree.find_all(exp.Select):
        scalar_subq = next((sub for proj in sel.expressions for sub in proj.find_all(exp.Subquery)), None)
        if scalar_subq is not None:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP013_CORRELATED_SCALAR_SUBQUERY",
                    severity=Severity.HIGH,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title="Scalar subquery inside SELECT projection",
                    description="Scalar subqueries in SELECT projections force nested re-evaluation or expensive decorrelation plans.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.45),
                    monthly_cost_impact_usd=round(base_cost * 0.45, 4),
                    original_snippet=scalar_subq.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Pre-aggregate in a CTE and attach via LEFT JOIN or window function.",
                )
            )
            break

    # LP014: Multiple COUNT(DISTINCT ...) in one SELECT causing multi-pass shuffles
    for sel in tree.find_all(exp.Select):
        distinct_counts = [
            c for c in sel.find_all(exp.Count)
            if isinstance(c.this, exp.Distinct) and c.find_ancestor(exp.Select) is sel
        ]
        if len(distinct_counts) >= 2:
            findings.append(
                AntiPatternFinding(
                    rule_id="LP014_MULTI_COUNT_DISTINCT",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=primary_table,
                    title=f"{len(distinct_counts)}x COUNT(DISTINCT ...) in one SELECT causes multi-pass shuffle",
                    description="Each distinct count adds an extra hash-repartition pass over the dataset.",
                    wasted_bytes_est=int(event.bytes_scanned * 0.3),
                    monthly_cost_impact_usd=round(base_cost * 0.3, 4),
                    original_snippet=sel.sql(dialect=event.dialect)[:180],
                    suggested_rewrite="Use APPROX_COUNT_DISTINCT(...) / HLL for telemetry dashboards, or pre-aggregate distinct keys in a CTE.",
                )
            )
            break

    # LP015: Same physical table scanned 2+ times directly without a shared CTE
    if tree.find(exp.With) is None:
        cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE) if cte.alias_or_name}
        table_counts: dict[str, int] = {}
        for tbl in tree.find_all(exp.Table):
            if isinstance(tbl.parent, (exp.Create, exp.Insert)) and tbl.parent.this is tbl:
                continue
            if not tbl.name or tbl.name.lower() in cte_names:
                continue
            canon = _match_catalog_name(tbl, catalog_names)
            table_counts[canon] = table_counts.get(canon, 0) + 1
        repeated = [(t, cnt) for t, cnt in table_counts.items() if cnt >= 2]
        if repeated:
            rep_tbl, rep_cnt = repeated[0]
            findings.append(
                AntiPatternFinding(
                    rule_id="LP015_REPEATED_TABLE_SCAN",
                    severity=Severity.MEDIUM,
                    query_id=event.query_id,
                    user_name=event.user_name,
                    table_name=rep_tbl,
                    title=f"Table {rep_tbl} scanned {rep_cnt}x without a shared CTE",
                    description="Scanning the same physical table multiple times in subqueries/self-joins multiplies I/O.",
                    wasted_bytes_est=int(event.bytes_scanned * ((rep_cnt - 1) / rep_cnt)),
                    monthly_cost_impact_usd=round(base_cost * ((rep_cnt - 1) / rep_cnt), 4),
                    original_snippet=tree.sql(dialect=event.dialect)[:180],
                    suggested_rewrite=f"Materialize filtered `{rep_tbl}` rows once in a `WITH base AS (...)` CTE or use window functions.",
                )
            )

    return findings


def analyze_workload_ast(
    events: Iterable[QueryEvent],
    catalog_map: dict[str, TableMetadata],
) -> list[AntiPatternFinding]:
    """Analyze a workload and aggregate repeated SQL patterns into prioritized FinOps findings."""
    grouped: dict[tuple[str, str | None, str], AntiPatternFinding] = {}
    counts: dict[tuple[str, str | None, str], int] = {}

    for ev in events:
        per_query = analyze_query_ast(ev, catalog_map)
        for f in per_query:
            norm_sql = re.sub(r"\s+", " ", ev.sql.strip().lower())
            sig = hashlib.sha1(norm_sql.encode("utf-8")).hexdigest()[:10]
            key = (f.rule_id, f.table_name, sig)
            if key not in grouped:
                grouped[key] = f.model_copy()
                counts[key] = 1
            else:
                agg = grouped[key]
                agg.wasted_bytes_est += f.wasted_bytes_est
                agg.monthly_cost_impact_usd = round(agg.monthly_cost_impact_usd + f.monthly_cost_impact_usd, 2)
                counts[key] += 1

    result: list[AntiPatternFinding] = []
    for key, finding in grouped.items():
        n = counts[key]
        if n > 1:
            finding.title = f"{finding.title} ({n}x/mo)"
        finding.monthly_cost_impact_usd = round(finding.monthly_cost_impact_usd, 2)
        result.append(finding)

    result.sort(key=lambda x: x.monthly_cost_impact_usd, reverse=True)
    return result
