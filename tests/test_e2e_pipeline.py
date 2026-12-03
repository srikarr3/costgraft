"""Full E2E integration test: demo warehouse -> AST/lineage -> detectors -> Parquet benchmark -> patches -> HTML/MD."""

from pathlib import Path

from ledger.ingest.demo_warehouse import build_demo_workspace
from ledger.pipeline import run_analysis_pipeline
from ledger.report.html_report import render_html_report, render_markdown_report


def test_full_e2e_pipeline(tmp_path: Path) -> None:
    ws = tmp_path / "demo_ws"
    out = tmp_path / "finops_out"

    info = build_demo_workspace(ws, num_events=30_000, num_orders=20_000, num_customers=2_000, num_legacy_clicks=10_000)
    assert info["table_count"] == 13
    assert info["query_event_count"] > 100

    report = run_analysis_pipeline(
        catalog_path=Path(info["catalog_path"]),
        query_log_path=Path(info["query_history_path"]),
        dbt_project_dir=Path(info["dbt_dir"]),
        duckdb_profiles_dir=Path(info["duckdb_profiles_dir"]),
        lake_dir=ws / "lake",
        out_dir=out,
        run_benchmark=True,
        apply_patches=False,
    )

    zombie_names = {n.table_name for n in report.tables if n.is_zombie}
    assert "analytics.mart_legacy_cohort_2024" in zombie_names
    assert "analytics.rpt_unused_attribution" in zombie_names
    assert "staging.stg_legacy_clicks" in zombie_names
    assert "analytics.fct_orders" not in zombie_names

    assert len(report.partition_recommendations) >= 2
    assert len(report.anti_patterns) >= 4
    assert len(report.column_lineage) >= 15
    assert len(report.patches) >= 4
    assert len(report.benchmarks) >= 1
    assert all(b.after_row_groups_pruned_est > 0 for b in report.benchmarks)

    html_doc = render_html_report(report)
    md_doc = render_markdown_report(report)
    assert "Ledger" in html_doc
    assert "mart_legacy_cohort_2024" in md_doc
    assert (out / "ledger_report.json").exists()
    assert list((out / "patches").glob("*.patch"))
