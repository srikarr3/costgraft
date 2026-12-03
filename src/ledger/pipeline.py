"""End-to-end FinOps analysis pipeline orchestrator."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from ledger.analyzer.ast_rules import analyze_workload_ast
from ledger.analyzer.lineage import build_lineage_graph
from ledger.detectors.benchmark import run_parquet_optimization_benchmark
from ledger.detectors.partitioning import analyze_partitioning
from ledger.detectors.zombies import detect_zombies_and_build_nodes
from ledger.ingest.collectors import load_duckdb_profile_events, load_query_events
from ledger.ingest.dbt_loader import load_dbt_project
from ledger.models import ExecutiveSummary, FinOpsReport, TableMetadata
from ledger.patches.generator import generate_patches


def load_table_catalog(catalog_path: Path) -> dict[str, TableMetadata]:
    """Load TableMetadata list JSON into canonical {table_name: TableMetadata} mapping."""
    raw = json.loads(catalog_path.read_text(encoding="utf-8"))
    catalog: dict[str, TableMetadata] = {}
    for item in raw:
        meta = TableMetadata.model_validate(item)
        catalog[meta.table_name.lower()] = meta
    return catalog


def run_analysis_pipeline(
    *,
    catalog_path: Path,
    query_log_path: Path,
    source_format: str = "auto",
    dbt_project_dir: Path | None = None,
    duckdb_profiles_dir: Path | None = None,
    lake_dir: Path | None = None,
    out_dir: Path | None = None,
    lookback_days: int = 30,
    run_benchmark: bool = True,
    apply_patches: bool = False,
) -> FinOpsReport:
    """Execute full E2E FinOps analysis: ingest -> AST/lineage -> detectors -> benchmark -> patches."""
    catalog_map = load_table_catalog(catalog_path)
    events = load_query_events(query_log_path, source_format=source_format)

    if duckdb_profiles_dir and duckdb_profiles_dir.exists():
        events.extend(load_duckdb_profile_events(duckdb_profiles_dir))

    dbt_models = load_dbt_project(dbt_project_dir) if dbt_project_dir else {}
    table_edges, col_edges = build_lineage_graph(catalog_map, dbt_models, events)

    table_nodes = detect_zombies_and_build_nodes(
        catalog_map,
        events,
        table_edges,
        lookback_days=lookback_days,
    )
    partition_recs = analyze_partitioning(catalog_map, events, table_nodes)
    anti_patterns = analyze_workload_ast(events, catalog_map)

    patches_dir = (out_dir / "patches") if out_dir else None
    patches = generate_patches(
        dbt_models=dbt_models,
        dbt_project_dir=dbt_project_dir,
        table_nodes=table_nodes,
        partition_recs=partition_recs,
        anti_patterns=anti_patterns,
        patches_out_dir=patches_dir,
        apply_changes=apply_patches,
    )

    benchmarks = []
    if run_benchmark and lake_dir and lake_dir.exists() and partition_recs:
        bench_dir = (out_dir / "benchmark_lake") if out_dir else (lake_dir.parent / "benchmark_lake")
        benchmarks = run_parquet_optimization_benchmark(lake_dir, bench_dir, partition_recs)

    total_compute_spend = sum(e.estimated_cost_usd for e in events)
    total_storage_spend = sum(n.storage_monthly_cost_usd for n in table_nodes)
    total_monthly_spend = round(total_compute_spend + total_storage_spend, 2)

    zombie_nodes = [n for n in table_nodes if n.is_zombie]
    zombie_savings = round(sum(n.zombie_savings_monthly_usd for n in zombie_nodes), 2)
    partition_savings = round(sum(r.estimated_monthly_savings_usd for r in partition_recs), 2)
    antipattern_savings = round(sum(a.monthly_cost_impact_usd for a in anti_patterns), 2)

    # Deduplicate overlapping savings between partition fixes and non-SARGable/SELECT* fixes conservatively:
    # zombie savings are 100% independent; partition + query rewrites share ~30% overlap on the same queries.
    combined_query_opt = round(partition_savings + antipattern_savings * 0.65, 2)
    total_savings = round(min(total_monthly_spend * 0.85, zombie_savings + combined_query_opt), 2)
    savings_pct = round((total_savings / total_monthly_spend) * 100.0, 1) if total_monthly_spend > 0 else 0.0

    summary = ExecutiveSummary(
        total_tables_analyzed=len(table_nodes),
        total_queries_analyzed=len(events),
        total_monthly_spend_usd=total_monthly_spend,
        total_estimated_monthly_savings_usd=total_savings,
        savings_pct=savings_pct,
        zombie_table_count=len(zombie_nodes),
        zombie_monthly_savings_usd=zombie_savings,
        partition_issue_count=len(partition_recs),
        partition_monthly_savings_usd=partition_savings,
        antipattern_count=len(anti_patterns),
        antipattern_monthly_savings_usd=antipattern_savings,
        patch_count=len(patches),
    )

    report = FinOpsReport(
        generated_at=datetime.now(timezone.utc),
        lookback_days=lookback_days,
        summary=summary,
        tables=table_nodes,
        table_edges=table_edges,
        column_lineage=col_edges,
        anti_patterns=anti_patterns,
        partition_recommendations=partition_recs,
        patches=patches,
        benchmarks=benchmarks,
        metadata={
            "catalog_path": str(catalog_path),
            "query_log_path": str(query_log_path),
            "dbt_project_dir": str(dbt_project_dir) if dbt_project_dir else None,
        },
    )

    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "ledger_report.json").write_text(report.model_dump_json(indent=2), encoding="utf-8")

    return report
