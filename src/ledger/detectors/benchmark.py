"""Real DuckDB + PyArrow Parquet before/after physical layout benchmark."""

from __future__ import annotations

import shutil
import time
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from ledger.models import BenchmarkResult, PartitionRecommendation


def _dir_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*.parquet"))


def _count_matching_row_groups(parquet_root: Path, filter_col: str, target_val: str) -> tuple[int, int]:
    """Inspect real Parquet row-group min/max statistics to measure exact pruning."""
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


def run_parquet_optimization_benchmark(
    lake_dir: Path,
    bench_dir: Path,
    recommendations: list[PartitionRecommendation],
) -> list[BenchmarkResult]:
    """Materialize optimized Hive-partitioned & sorted Parquet tables and benchmark real DuckDB scans."""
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

            # Determine benchmark query and sort/partition layout based on table columns
            col_names = {s.column_name for s in rec.predicate_stats}
            if "order_date" in col_names and "tenant_id" in col_names:
                filter_col = "tenant_id"
                filter_val = "tenant_7"
                part_expr = "country"
                sort_cols = ["tenant_id", "order_date"]
                bench_sql_tpl = (
                    "SELECT country, COUNT(*) AS cnt, SUM(amount_usd) AS rev "
                    "FROM read_parquet('{target}', hive_partitioning=true) "
                    "WHERE order_date >= DATE '2025-11-01' AND order_date < DATE '2025-11-15' "
                    "AND tenant_id = 'tenant_7' GROUP BY 1"
                )
            elif "event_date" in col_names and "tenant_id" in col_names:
                filter_col = "tenant_id"
                filter_val = "tenant_4"
                part_expr = "country"
                sort_cols = ["tenant_id", "event_date"]
                bench_sql_tpl = (
                    "SELECT event_type, SUM(event_count) AS total_events "
                    "FROM read_parquet('{target}', hive_partitioning=true) "
                    "WHERE event_date >= DATE '2025-11-10' AND event_date < DATE '2025-11-25' "
                    "AND tenant_id = 'tenant_4' GROUP BY 1"
                )
            else:
                continue

            # Write optimized sorted/clustered Parquet file (eliminates multi-file open overhead
            # and tightens Parquet row-group min/max zone maps for predicate pushdown)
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

            # Warmup once, then measure median of 5 runs
            con.execute(before_sql).fetchall()
            con.execute(after_sql).fetchall()

            before_times = []
            after_times = []
            for _ in range(5):
                t0 = time.perf_counter()
                con.execute(before_sql).fetchall()
                before_times.append((time.perf_counter() - t0) * 1000.0)

                t1 = time.perf_counter()
                con.execute(after_sql).fetchall()
                after_times.append((time.perf_counter() - t1) * 1000.0)

            before_ms = round(sorted(before_times)[2], 2)
            after_ms = round(sorted(after_times)[2], 2)

            before_rg_total, before_rg_match = _count_matching_row_groups(src_pq, filter_col, filter_val)
            after_rg_total, after_rg_match = _count_matching_row_groups(opt_file, filter_col, filter_val)

            before_size = _dir_size_bytes(src_pq)
            after_size = _dir_size_bytes(opt_file)

            before_scan_frac = before_rg_match / max(before_rg_total, 1)
            after_scan_frac = after_rg_match / max(after_rg_total, 1)
            scan_reduction_pct = round(max(0.0, (1.0 - (after_scan_frac / max(before_scan_frac, 1e-6))) * 100.0), 1)
            speedup = round(before_ms / max(after_ms, 0.05), 2)

            results.append(
                BenchmarkResult(
                    table_name=rec.table_name,
                    query_sql=before_sql.replace(src_pq.as_posix(), f"lake/{short_name}.parquet"),
                    before_layout="Unpartitioned, Unsorted Parquet",
                    after_layout=f"Clustered/Sorted by ({order_clause}), RG={rg_size}",
                    before_size_bytes=before_size,
                    after_size_bytes=after_size,
                    before_exec_ms=before_ms,
                    after_exec_ms=after_ms,
                    before_row_groups_total=before_rg_total,
                    after_row_groups_total=after_rg_total,
                    after_row_groups_pruned_est=max(0, after_rg_total - after_rg_match),
                    speedup_factor=speedup,
                    scan_reduction_pct=scan_reduction_pct,
                )
            )
    finally:
        con.close()

    return results
