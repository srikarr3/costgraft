"""Real DuckDB EXPLAIN (ANALYZE, FORMAT JSON) + PyArrow Parquet before/after physical layout benchmarks."""

from __future__ import annotations

import json
import shutil
import time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from ledger.models import BenchmarkResult, PartitionRecommendation


def _dir_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*.parquet"))


def _count_matching_row_groups(parquet_root: Path, filter_col: str, target_val: str) -> tuple[int, int]:
    """Inspect Parquet row-group min/max statistics to measure zone-map pruning."""
    files = [parquet_root] if parquet_root.is_file() else sorted(parquet_root.rglob("*.parquet"))
    total_rg = 0
    matching_rg = 0
    for f in files:
        pf = pq.ParquetFile(f)
        meta = pf.metadata
        schema_names = pf.schema_arrow.names
        col_idx = schema_names.index(filter_col) if filter_col in schema_names else None
        for rg_i in range(meta.num_row_groups):
            total_rg += 1
            if col_idx is None:
                matching_rg += 1
                continue
            stats = meta.row_group(rg_i).column(col_idx).statistics
            if stats is None or not stats.has_min_max:
                matching_rg += 1
                continue
            lo = str(stats.min)
            hi = str(stats.max)
            if lo <= target_val <= hi:
                matching_rg += 1
    return total_rg, matching_rg


def extract_duckdb_explain_metrics(con: duckdb.DuckDBPyConnection, sql: str) -> dict[str, int]:
    """Run EXPLAIN (ANALYZE, FORMAT JSON) and extract real bytes_scanned, rows_scanned, and row_groups_scanned."""
    res = con.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}").fetchall()
    raw_json = res[0][1] if res and len(res[0]) > 1 else "{}"
    parsed = json.loads(raw_json)
    io_bytes = int((parsed.get("io") or {}).get("total_bytes_read") or 0)

    metrics = {
        "io_bytes_read": io_bytes,
        "bytes_scanned": 0,
        "rows_scanned": 0,
        "row_groups_scanned": 0,
        "total_row_groups_to_scan": 0,
    }

    def _walk(op: dict[str, Any]) -> None:
        op_type = str(op.get("type") or "").upper()
        op_name = str(op.get("name") or "").upper()
        if "SCAN" in op_type or "PARQUET" in op_name:
            metrics["bytes_scanned"] += int(op.get("bytes_scanned") or 0)
            metrics["rows_scanned"] += int(op.get("rows_scanned") or 0)
            metrics["row_groups_scanned"] += int(op.get("row_groups_scanned") or 0)
            metrics["total_row_groups_to_scan"] += int(op.get("total_row_groups_to_scan") or 0)
        for child in op.get("children", []):
            if isinstance(child, dict):
                _walk(child)

    for root in parsed.get("operator", []):
        if isinstance(root, dict):
            _walk(root)

    if metrics["bytes_scanned"] == 0 and io_bytes > 0:
        metrics["bytes_scanned"] = io_bytes
    return metrics


def _median_exec_ms(con: duckdb.DuckDBPyConnection, sql: str, runs: int = 5) -> float:
    con.execute(sql).fetchall()
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        con.execute(sql).fetchall()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return round(sorted(samples)[len(samples) // 2], 2)


def run_parquet_optimization_benchmark(
    lake_dir: Path,
    bench_dir: Path,
    recommendations: list[PartitionRecommendation],
) -> list[BenchmarkResult]:
    """Materialize clustered Parquet tables and benchmark real DuckDB EXPLAIN ANALYZE metrics."""
    if not lake_dir.exists():
        return []
    if bench_dir.exists():
        shutil.rmtree(bench_dir)
    bench_dir.mkdir(parents=True, exist_ok=True)

    results: list[BenchmarkResult] = []
    con = duckdb.connect(":memory:")
    try:
        for rec in recommendations[:2]:
            short_name = rec.table_name.split(".")[-1]
            src_pq = lake_dir / f"{short_name}.parquet"
            if not src_pq.exists():
                continue

            col_names = {s.column_name for s in rec.predicate_stats}
            if "order_date" in col_names and "tenant_id" in col_names:
                filter_col = "tenant_id"
                filter_val = "tenant_7"
                sort_cols = ["tenant_id", "order_date"]
                bench_sql_tpl = (
                    "SELECT country, COUNT(*) AS cnt, SUM(amount_usd) AS rev "
                    "FROM read_parquet('{target}') "
                    "WHERE order_date >= DATE '2025-11-01' AND order_date < DATE '2025-11-15' "
                    "AND tenant_id = 'tenant_7' GROUP BY 1"
                )
            elif "event_date" in col_names and "tenant_id" in col_names:
                filter_col = "tenant_id"
                filter_val = "tenant_4"
                sort_cols = ["tenant_id", "event_date"]
                bench_sql_tpl = (
                    "SELECT event_type, SUM(event_count) AS total_events "
                    "FROM read_parquet('{target}') "
                    "WHERE event_date >= DATE '2025-11-10' AND event_date < DATE '2025-11-25' "
                    "AND tenant_id = 'tenant_4' GROUP BY 1"
                )
            else:
                continue

            opt_file = bench_dir / f"{short_name}_clustered.parquet"
            order_clause = ", ".join(sort_cols)
            rg_size = max(1024, min(10_000, (rec.row_count or 50_000) // 36))
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{src_pq.as_posix()}')
                    ORDER BY {order_clause}
                )
                TO '{opt_file.as_posix()}'
                (FORMAT PARQUET, ROW_GROUP_SIZE {rg_size});
                """
            )

            before_sql = bench_sql_tpl.format(target=src_pq.as_posix())
            after_sql = bench_sql_tpl.format(target=opt_file.as_posix())

            before_ms = _median_exec_ms(con, before_sql)
            after_ms = _median_exec_ms(con, after_sql)
            before_exp = extract_duckdb_explain_metrics(con, before_sql)
            after_exp = extract_duckdb_explain_metrics(con, after_sql)

            before_rg_total, before_rg_match = _count_matching_row_groups(src_pq, filter_col, filter_val)
            after_rg_total, after_rg_match = _count_matching_row_groups(opt_file, filter_col, filter_val)

            before_bytes_scanned = before_exp["bytes_scanned"]
            after_bytes_scanned = after_exp["bytes_scanned"]
            if before_bytes_scanned > 0 and after_bytes_scanned >= 0:
                bytes_reduction = (1.0 - (after_bytes_scanned / before_bytes_scanned)) * 100.0
            else:
                bytes_reduction = 0.0

            rg_reduction = (1.0 - (after_rg_match / max(after_rg_total, 1)) / max(before_rg_match / max(before_rg_total, 1), 1e-6)) * 100.0
            scan_reduction_pct = round(max(0.0, max(bytes_reduction, rg_reduction)), 1)
            speedup = round(before_ms / max(after_ms, 0.05), 2)

            results.append(
                BenchmarkResult(
                    table_name=rec.table_name,
                    query_sql=before_sql.replace(src_pq.as_posix(), f"lake/{short_name}.parquet"),
                    before_layout="Unpartitioned, Unsorted Parquet",
                    after_layout=f"Clustered/Sorted by ({order_clause}), RG={rg_size}",
                    before_size_bytes=_dir_size_bytes(src_pq),
                    after_size_bytes=_dir_size_bytes(opt_file),
                    before_exec_ms=before_ms,
                    after_exec_ms=after_ms,
                    before_bytes_scanned=before_bytes_scanned,
                    after_bytes_scanned=after_bytes_scanned,
                    before_rows_scanned=before_exp["rows_scanned"] or None,
                    after_rows_scanned=after_exp["rows_scanned"] or None,
                    before_row_groups_total=before_rg_total,
                    before_row_groups_scanned=before_exp["row_groups_scanned"] or before_rg_match,
                    after_row_groups_total=after_rg_total,
                    after_row_groups_scanned=after_exp["row_groups_scanned"] or after_rg_match,
                    after_row_groups_pruned_est=max(0, after_rg_total - after_rg_match),
                    speedup_factor=speedup,
                    scan_reduction_pct=scan_reduction_pct,
                )
            )
    finally:
        con.close()

    return results


def run_scale_benchmark(
    out_dir: Path,
    *,
    num_rows: int = 3_000_000,
) -> BenchmarkResult:
    """Run a multi-million-row real DuckDB EXPLAIN ANALYZE benchmark on unsorted vs clustered Parquet."""
    out_dir.mkdir(parents=True, exist_ok=True)
    unsorted_pq = out_dir / "scale_events_unsorted.parquet"
    clustered_pq = out_dir / "scale_events_clustered.parquet"

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    i AS event_id,
                    'tenant_' || lpad(CAST((i * 19) % 200 AS VARCHAR), 3, '0') AS tenant_id,
                    DATE '2025-01-01' + CAST((i * 23) % 365 AS INTEGER) AS event_date,
                    CASE i % 5
                        WHEN 0 THEN 'page_view'
                        WHEN 1 THEN 'checkout_start'
                        WHEN 2 THEN 'purchase'
                        WHEN 3 THEN 'api_call'
                        ELSE 'export_csv'
                    END AS event_type,
                    CASE i % 6
                        WHEN 0 THEN 'US'
                        WHEN 1 THEN 'DE'
                        WHEN 2 THEN 'GB'
                        WHEN 3 THEN 'IN'
                        WHEN 4 THEN 'CA'
                        ELSE 'FR'
                    END AS country,
                    ROUND(10.0 + ((i * 73) % 500), 2) AS revenue_usd,
                    'ua_payload_' || repeat(chr(CAST(65 + (i % 26) AS INTEGER)), 24) AS payload
                FROM range(1, {num_rows + 1}) t(i)
                ORDER BY hash(i)
            )
            TO '{unsorted_pq.as_posix()}'
            (FORMAT PARQUET, ROW_GROUP_SIZE 50000);
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM read_parquet('{unsorted_pq.as_posix()}')
                ORDER BY tenant_id, event_date
            )
            TO '{clustered_pq.as_posix()}'
            (FORMAT PARQUET, ROW_GROUP_SIZE 50000);
            """
        )

        tpl = (
            "SELECT country, event_type, COUNT(*) AS cnt, SUM(revenue_usd) AS rev "
            "FROM read_parquet('{target}') "
            "WHERE tenant_id = 'tenant_042' "
            "AND event_date >= DATE '2025-11-01' AND event_date < DATE '2025-12-01' "
            "GROUP BY 1, 2"
        )
        before_sql = tpl.format(target=unsorted_pq.as_posix())
        after_sql = tpl.format(target=clustered_pq.as_posix())

        before_ms = _median_exec_ms(con, before_sql, runs=5)
        after_ms = _median_exec_ms(con, after_sql, runs=5)
        before_exp = extract_duckdb_explain_metrics(con, before_sql)
        after_exp = extract_duckdb_explain_metrics(con, after_sql)

        before_rg_total, before_rg_match = _count_matching_row_groups(unsorted_pq, "tenant_id", "tenant_042")
        after_rg_total, after_rg_match = _count_matching_row_groups(clustered_pq, "tenant_id", "tenant_042")

        b_scan = max(before_exp["bytes_scanned"], 1)
        a_scan = after_exp["bytes_scanned"]
        scan_reduction_pct = round(max(0.0, (1.0 - (a_scan / b_scan)) * 100.0), 1)
        speedup = round(before_ms / max(after_ms, 0.05), 2)

        return BenchmarkResult(
            table_name=f"scale_events ({num_rows:,} rows)",
            query_sql=tpl.format(target="scale_events.parquet"),
            before_layout="Unsorted Parquet (ROW_GROUP_SIZE=50k)",
            after_layout="Clustered/Sorted by (tenant_id, event_date), RG=50k",
            before_size_bytes=_dir_size_bytes(unsorted_pq),
            after_size_bytes=_dir_size_bytes(clustered_pq),
            before_exec_ms=before_ms,
            after_exec_ms=after_ms,
            before_bytes_scanned=before_exp["bytes_scanned"],
            after_bytes_scanned=after_exp["bytes_scanned"],
            before_rows_scanned=before_exp["rows_scanned"] or None,
            after_rows_scanned=after_exp["rows_scanned"] or None,
            before_row_groups_total=before_rg_total,
            before_row_groups_scanned=before_exp["row_groups_scanned"] or before_rg_match,
            after_row_groups_total=after_rg_total,
            after_row_groups_scanned=after_exp["row_groups_scanned"] or after_rg_match,
            after_row_groups_pruned_est=max(0, after_rg_total - after_rg_match),
            speedup_factor=speedup,
            scan_reduction_pct=scan_reduction_pct,
        )
    finally:
        con.close()
