"""Rich Typer CLI for Ledger FinOps & Anti-Pattern Profiler."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import typer
import uvicorn
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from ledger.ingest.demo_warehouse import build_demo_workspace
from ledger.models import FinOpsReport
from ledger.pipeline import run_analysis_pipeline
from ledger.report.html_report import render_html_report, render_markdown_report

app = typer.Typer(
    name="ledger",
    help="Ledger: Warehouse FinOps & SQL Anti-Pattern Profiler (Dead Mart & Cost Killer).",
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
            title="Ledger Demo Initialized",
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
    console.print(f"[bold green]Serving Ledger FinOps Dashboard at[/bold green] http://{host}:{port}")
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
            title="Ledger FinOps Audit Summary",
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
        bt = Table(title="Real DuckDB + Parquet Before/After Benchmarks")
        bt.add_column("Table", style="cyan")
        bt.add_column("Before (ms)", justify="right")
        bt.add_column("After (ms)", justify="right", style="green")
        bt.add_column("Speedup", justify="right", style="bold green")
        bt.add_column("Row-Group Pruning", justify="right", style="bold green")
        for b in report.benchmarks:
            bt.add_row(
                b.table_name,
                f"{b.before_exec_ms:.2f}",
                f"{b.after_exec_ms:.2f}",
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
