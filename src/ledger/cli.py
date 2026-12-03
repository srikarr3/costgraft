"""Rich Typer CLI for CostGraft / Ledger FinOps & Anti-Pattern Profiler."""

from __future__ import annotations

import json
from pathlib import Path
from typing import List, Optional

import typer
import uvicorn
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from ledger.analyzer.sql_gate import check_sql_paths
from ledger.detectors.benchmark import run_scale_benchmark
from ledger.ingest.demo_warehouse import build_demo_workspace
from ledger.ingest.live_connectors import pull_bigquery_live, pull_postgres_live, pull_snowflake_live
from ledger.models import FinOpsReport, Severity
from ledger.patches.pr_bot import open_finops_pr
from ledger.pipeline import load_table_catalog, run_analysis_pipeline
from ledger.report.html_report import render_html_report, render_markdown_report

app = typer.Typer(
    name="costgraft",
    help="CostGraft: Warehouse FinOps, Column Lineage & SQL Anti-Pattern Profiler.",
    no_args_is_help=True,
)
console = Console()


@app.command("init-demo")
def init_demo(
    workspace: Path = typer.Option(Path("demo_workspace"), "--workspace", "-w", help="Output directory for demo warehouse."),
    events: int = typer.Option(250_000, "--events", help="Number of raw_events rows to generate."),
    orders: int = typer.Option(120_000, "--orders", help="Number of raw_orders rows to generate."),
) -> None:
    """Create a realistic DuckDB + Parquet warehouse, dbt project, and 30-day query logs."""
    console.print(f"[bold cyan]Building demo warehouse in[/bold cyan] [white]{workspace}[/white]...")
    info = build_demo_workspace(workspace, num_events=events, num_orders=orders)
    console.print(
        Panel.fit(
            f"[green]Demo warehouse ready![/green]\n"
            f"DuckDB: [cyan]{info['duckdb_path']}[/cyan]\n"
            f"dbt Project: [cyan]{info['dbt_dir']}[/cyan]\n"
            f"Tables: [bold]{info['table_count']}[/bold] | Query Events (30d): [bold]{info['query_event_count']}[/bold]",
            title="CostGraft Demo Initialized",
        )
    )


@app.command("analyze")
def analyze(
    catalog: Path = typer.Option(Path("demo_workspace/table_catalog.json"), "--catalog", "-c", help="Path to table_catalog.json"),
    query_log: Path = typer.Option(Path("demo_workspace/query_history.jsonl"), "--query-log", "-q", help="Path to query log (JSONL, Snowflake CSV, BigQuery JSON, Postgres)"),
    source_format: str = typer.Option("auto", "--format", "-f", help="Input log format: auto|jsonl|snowflake|bigquery|postgres|duckdb_profile"),
    dbt_dir: Optional[Path] = typer.Option(Path("demo_workspace/dbt_project"), "--dbt-dir", help="Optional dbt project directory for lineage & PR patches."),
    profiles_dir: Optional[Path] = typer.Option(Path("demo_workspace/duckdb_profiles"), "--profiles-dir", help="Optional DuckDB JSON profile directory."),
    lake_dir: Optional[Path] = typer.Option(Path("demo_workspace/lake"), "--lake-dir", help="Optional Parquet lake directory for real before/after benchmarks."),
    out_dir: Path = typer.Option(Path("demo_workspace/finops_out"), "--out-dir", "-o", help="Directory to write JSON, HTML, Markdown, and .patch outputs."),
    lookback_days: int = typer.Option(30, "--lookback-days", help="Consumer inactivity window in days."),
    no_benchmark: bool = typer.Option(False, "--no-benchmark", help="Skip live Parquet physical layout benchmark."),
    apply_patches: bool = typer.Option(False, "--apply", help="Apply generated dbt model/schedule patches in place."),
) -> None:
    """Run full E2E FinOps analysis: AST anti-patterns, column lineage, zombies, partitioning, benchmarks, and PR patches."""
    dbt_path = dbt_dir if dbt_dir and dbt_dir.exists() else None
    prof_path = profiles_dir if profiles_dir and profiles_dir.exists() else None
    lake_path = lake_dir if lake_dir and lake_dir.exists() else None

    report = run_analysis_pipeline(
        catalog_path=catalog,
        query_log_path=query_log,
        source_format=source_format,
        dbt_project_dir=dbt_path,
        duckdb_profiles_dir=prof_path,
        lake_dir=lake_path,
        out_dir=out_dir,
        lookback_days=lookback_days,
        run_benchmark=not no_benchmark,
        apply_patches=apply_patches,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    html_path = out_dir / "ledger_report.html"
    md_path = out_dir / "ledger_report.md"
    html_path.write_text(render_html_report(report), encoding="utf-8")
    md_path.write_text(render_markdown_report(report), encoding="utf-8")

    _print_rich_summary(report, out_dir, html_path, md_path)


@app.command("check")
def check(
    paths: List[Path] = typer.Argument(..., help="SQL files or directories (e.g. dbt models/) to check."),
    dialect: str = typer.Option("duckdb", "--dialect", "-d", help="SQL dialect: duckdb|snowflake|bigquery|postgres"),
    catalog: Optional[Path] = typer.Option(None, "--catalog", "-c", help="Optional table_catalog.json for schema-aware checks."),
    fail_on: str = typer.Option("high", "--fail-on", help="Fail exit code on severity >= critical|high|medium|low|none"),
    output_format: str = typer.Option("table", "--format", "-f", help="Output format: table|json|github"),
) -> None:
    """CI / Pre-commit SQL FinOps gate: block costly SQL anti-patterns before merge."""
    cat_map = load_table_catalog(catalog) if catalog and catalog.exists() else {}
    threshold = None if fail_on.lower() == "none" else Severity(fail_on.lower())
    violations, should_fail = check_sql_paths(paths, dialect=dialect, catalog_map=cat_map, fail_on=threshold)

    if output_format == "json":
        payload = [
            {"file": str(v.file_path), **v.finding.model_dump(mode="json")}
            for v in violations
        ]
        typer.echo(json.dumps(payload, indent=2))
    elif output_format == "github":
        for v in violations:
            level = "error" if v.finding.severity in (Severity.CRITICAL, Severity.HIGH) else "warning"
            typer.echo(
                f"::{level} file={v.file_path.as_posix()}::"
                f"[{v.finding.rule_id}] {v.finding.title} | Fix: {v.finding.suggested_rewrite or ''}"
            )
    else:
        if not violations:
            console.print("[bold green]CostGraft SQL Gate passed: 0 anti-patterns found.[/bold green]")
        else:
            tbl = Table(title=f"CostGraft SQL Gate ({len(violations)} finding(s))")
            tbl.add_column("File", style="cyan")
            tbl.add_column("Severity")
            tbl.add_column("Rule")
            tbl.add_column("Finding & Fix")
            for v in violations:
                tbl.add_row(
                    str(v.file_path),
                    v.finding.severity.value.upper(),
                    v.finding.rule_id,
                    f"{v.finding.title}\n[green]Fix:[/green] {v.finding.suggested_rewrite or ''}",
                )
            console.print(tbl)

    if should_fail:
        raise typer.Exit(code=1)


@app.command("pull")
def pull(
    source: str = typer.Argument(..., help="Live source: postgres | snowflake | bigquery"),
    out_dir: Path = typer.Option(Path("live_workspace"), "--out-dir", "-o", help="Output directory for pulled catalog & query logs."),
    dsn: Optional[str] = typer.Option(None, "--dsn", help="Postgres DSN (e.g. postgresql://costgraft:costgraft_dev@localhost:5432/warehouse)"),
    project: Optional[str] = typer.Option(None, "--project", help="BigQuery GCP project ID."),
    database: str = typer.Option("ANALYTICS", "--database", help="Snowflake database name."),
    lookback_days: int = typer.Option(30, "--lookback-days"),
) -> None:
    """Pull real query history & table metadata from a live Postgres, Snowflake, or BigQuery warehouse."""
    src = source.lower()
    if src == "postgres":
        if not dsn:
            raise typer.BadParameter("--dsn is required for postgres.")
        res = pull_postgres_live(dsn, out_dir)
    elif src == "snowflake":
        res = pull_snowflake_live(out_dir, database=database, lookback_days=lookback_days)
    elif src == "bigquery":
        if not project:
            raise typer.BadParameter("--project is required for bigquery.")
        res = pull_bigquery_live(project, out_dir, lookback_days=lookback_days)
    else:
        raise typer.BadParameter("Supported sources: postgres, snowflake, bigquery")

    console.print(Panel.fit(json.dumps(res, indent=2), title=f"Pulled Live Metadata ({src})"))


@app.command("bench-scale")
def bench_scale(
    rows: int = typer.Option(3_000_000, "--rows", "-n", help="Number of rows to benchmark in DuckDB + Parquet."),
    out_dir: Path = typer.Option(Path("demo_workspace/scale_bench"), "--out-dir", "-o"),
) -> None:
    """Run a multi-million-row DuckDB EXPLAIN (ANALYZE, FORMAT JSON) Parquet clustering benchmark."""
    console.print(f"[bold cyan]Running {rows:,}-row DuckDB EXPLAIN ANALYZE Parquet benchmark...[/bold cyan]")
    res = run_scale_benchmark(out_dir, num_rows=rows)
    tbl = Table(title=f"Scale Benchmark ({rows:,} rows)")
    tbl.add_column("Metric", style="cyan")
    tbl.add_column("Before (Unsorted)", justify="right")
    tbl.add_column("After (Clustered)", justify="right", style="bold green")
    tbl.add_row("Median Query Latency", f"{res.before_exec_ms:.2f} ms", f"{res.after_exec_ms:.2f} ms ({res.speedup_factor:.2f}x)")
    tbl.add_row("DuckDB Bytes Scanned", f"{res.before_bytes_scanned:,} B", f"{res.after_bytes_scanned:,} B (-{res.scan_reduction_pct:.1f}%)")
    tbl.add_row("Row Groups Scanned", f"{res.before_row_groups_scanned}/{res.before_row_groups_total}", f"{res.after_row_groups_scanned}/{res.after_row_groups_total}")
    tbl.add_row("Rows Scanned (Engine)", f"{res.before_rows_scanned or 0:,}", f"{res.after_rows_scanned or 0:,}")
    console.print(tbl)


@app.command("open-pr")
def open_pr(
    report_json: Path = typer.Option(Path("demo_workspace/finops_out/ledger_report.json"), "--report", "-r"),
    repo_dir: Path = typer.Option(Path("."), "--repo-dir"),
    patches_dir: Optional[Path] = typer.Option(Path("demo_workspace/finops_out/patches"), "--patches-dir"),
    base_branch: str = typer.Option("main", "--base"),
    execute: bool = typer.Option(False, "--execute", help="Actually create branch, commit, push, and call `gh pr create`."),
) -> None:
    """Open an automated GitHub PR with CostGraft FinOps fixes (dry-run by default)."""
    report = FinOpsReport.model_validate(json.loads(report_json.read_text(encoding="utf-8")))
    res = open_finops_pr(
        report,
        repo_dir=repo_dir,
        base_branch=base_branch,
        patches_dir=patches_dir,
        dry_run=not execute,
    )
    console.print(Panel.fit(json.dumps(res, indent=2), title="CostGraft PR Bot"))


@app.command("serve")
def serve(
    report_json: Path = typer.Option(Path("demo_workspace/finops_out/ledger_report.json"), "--report", "-r", help="Path to ledger_report.json"),
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(8787, "--port"),
) -> None:
    """Launch the interactive FinOps dashboard & REST API."""
    from ledger.api.app import create_app

    data = json.loads(report_json.read_text(encoding="utf-8"))
    report = FinOpsReport.model_validate(data)
    console.print(f"[bold green]Serving CostGraft FinOps Dashboard at[/bold green] http://{host}:{port}")
    uvicorn.run(create_app(report), host=host, port=port, log_level="warning")


def _print_rich_summary(report: FinOpsReport, out_dir: Path, html_path: Path, md_path: Path) -> None:
    s = report.summary
    console.print(
        Panel.fit(
            f"[bold]Monthly Spend:[/bold] ${s.total_monthly_spend_usd:,.2f}/mo  |  "
            f"[bold green]Estimated Savings:[/bold green] [bold green]${s.total_estimated_monthly_savings_usd:,.2f}/mo ({s.savings_pct:.1f}%)[/bold green]\n"
            f"Zombies: [bold red]{s.zombie_table_count}[/bold red] (${s.zombie_monthly_savings_usd:,.2f}/mo)  |  "
            f"Partition Issues: [bold yellow]{s.partition_issue_count}[/bold yellow] (${s.partition_monthly_savings_usd:,.2f}/mo)  |  "
            f"SQL Anti-Patterns: [bold cyan]{s.antipattern_count}[/bold cyan]  |  "
            f"Patches: [bold]{s.patch_count}[/bold]",
            title="CostGraft FinOps Audit Summary",
        )
    )

    zt = Table(title="Zombie Tables & Transitive Dead Marts")
    zt.add_column("Table", style="cyan")
    zt.add_column("Layer")
    zt.add_column("Producer Runs", justify="right")
    zt.add_column("Consumer Reads", justify="right")
    zt.add_column("Savings/mo", justify="right", style="bold red")
    for n in report.tables:
        if n.is_zombie:
            zt.add_row(
                n.table_name,
                n.layer,
                str(n.producer_runs_30d),
                str(n.direct_consumer_reads_30d),
                f"${n.zombie_savings_monthly_usd:,.2f}",
            )
    console.print(zt)

    if report.benchmarks:
        bt = Table(title="Real DuckDB EXPLAIN ANALYZE + Parquet Benchmarks")
        bt.add_column("Table", style="cyan")
        bt.add_column("Before (ms)", justify="right")
        bt.add_column("After (ms)", justify="right", style="green")
        bt.add_column("Bytes Scanned", justify="right")
        bt.add_column("Speedup", justify="right", style="bold green")
        bt.add_column("Scan Reduction", justify="right", style="bold green")
        for b in report.benchmarks:
            bt.add_row(
                b.table_name,
                f"{b.before_exec_ms:.2f}",
                f"{b.after_exec_ms:.2f}",
                f"{b.before_bytes_scanned:,} -> {b.after_bytes_scanned:,}",
                f"{b.speedup_factor:.2f}x",
                f"{b.scan_reduction_pct:.1f}% ({b.after_row_groups_pruned_est}/{b.after_row_groups_total} pruned)",
            )
        console.print(bt)

    console.print(f"\n[bold]Artifacts written to:[/bold] {out_dir}")
    console.print(f"  - Interactive HTML Report: [cyan]{html_path}[/cyan]")
    console.print(f"  - Markdown Report:         [cyan]{md_path}[/cyan]")
    console.print(f"  - PR Patches:              [cyan]{out_dir / 'patches'}[/cyan]")


if __name__ == "__main__":
    app()
