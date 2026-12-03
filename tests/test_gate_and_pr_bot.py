"""Tests for CI SQL gate (`costgraft check`), PR bot, and DuckDB EXPLAIN ANALYZE benchmark."""

from datetime import datetime, timezone
from pathlib import Path

from typer.testing import CliRunner

from ledger.analyzer.sql_gate import check_sql_paths
from ledger.cli import app
from ledger.detectors.benchmark import run_scale_benchmark
from ledger.models import ExecutiveSummary, FinOpsReport, Severity
from ledger.patches.pr_bot import open_finops_pr


def test_sql_gate_blocks_bad_sql_and_passes_clean_sql(tmp_path: Path) -> None:
    bad_sql = tmp_path / "bad_model.sql"
    bad_sql.write_text(
        "{{ config(materialized='table') }}\n"
        "SELECT * FROM {{ ref('fct_orders') }} WHERE YEAR(order_date) = 2026;\n",
        encoding="utf-8",
    )
    good_sql = tmp_path / "good_model.sql"
    good_sql.write_text(
        "{{ config(materialized='table') }}\n"
        "SELECT order_id, order_date, amount_usd FROM {{ ref('fct_orders') }} "
        "WHERE order_date >= DATE '2026-01-01' AND order_date < DATE '2027-01-01';\n",
        encoding="utf-8",
    )

    violations, should_fail = check_sql_paths([bad_sql], fail_on=Severity.HIGH)
    assert should_fail is True
    rule_ids = {v.finding.rule_id for v in violations}
    assert "LP001_SELECT_STAR" in rule_ids
    assert "LP002_NON_SARGABLE_PREDICATE" in rule_ids

    clean_violations, clean_fail = check_sql_paths([good_sql], fail_on=Severity.HIGH)
    assert clean_fail is False
    assert clean_violations == []

    runner = CliRunner()
    res_bad = runner.invoke(app, ["check", str(bad_sql), "--fail-on", "high", "--format", "github"])
    assert res_bad.exit_code == 1
    assert "::error" in res_bad.stdout

    res_good = runner.invoke(app, ["check", str(good_sql), "--fail-on", "high"])
    assert res_good.exit_code == 0


def test_scale_benchmark_real_explain_analyze(tmp_path: Path) -> None:
    res = run_scale_benchmark(tmp_path / "scale", num_rows=120_000)
    assert res.before_bytes_scanned > 0
    assert res.after_bytes_scanned > 0
    assert res.after_bytes_scanned < res.before_bytes_scanned
    assert res.scan_reduction_pct >= 50.0
    assert res.after_row_groups_pruned_est > 0


def test_pr_bot_dry_run(tmp_path: Path) -> None:
    report = FinOpsReport(
        generated_at=datetime.now(timezone.utc),
        summary=ExecutiveSummary(
            total_tables_analyzed=5,
            total_queries_analyzed=100,
            total_monthly_spend_usd=500.0,
            total_estimated_monthly_savings_usd=150.0,
            savings_pct=30.0,
            zombie_table_count=2,
            zombie_monthly_savings_usd=80.0,
            partition_issue_count=1,
            partition_monthly_savings_usd=70.0,
            antipattern_count=3,
            antipattern_monthly_savings_usd=20.0,
            patch_count=4,
        ),
    )
    out = open_finops_pr(report, repo_dir=tmp_path, dry_run=True)
    assert out["dry_run"] is True
    assert "save $150/mo" in out["title"]
    assert out["branch"].startswith("finops/costgraft-fixes-")
