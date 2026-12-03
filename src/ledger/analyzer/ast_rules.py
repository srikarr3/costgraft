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
