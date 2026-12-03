"""Partition-pruning failure detector and partition/clustering recommender."""

from __future__ import annotations

from collections import defaultdict

from ledger.analyzer.ast_rules import ExtractedPredicate, extract_predicates
from ledger.models import (
    PartitionRecommendation,
    PredicateStat,
    QueryEvent,
    RoleType,
    TableLineageNode,
    TableMetadata,
)


def _is_date_or_time_type(dtype: str) -> bool:
    u = dtype.upper()
    return any(tok in u for tok in ("DATE", "TIME", "TIMESTAMP"))


def analyze_partitioning(
    catalog_map: dict[str, TableMetadata],
    events: list[QueryEvent],
    table_nodes: list[TableLineageNode],
) -> list[PartitionRecommendation]:
    """Detect partition-pruning failures and recommend PARTITION BY / CLUSTER BY keys."""
    node_map = {n.table_name: n for n in table_nodes}

    # Gather predicates per (table, column)
    pred_buckets: dict[tuple[str, str], list[ExtractedPredicate]] = defaultdict(list)
    table_consumer_events: dict[str, list[QueryEvent]] = defaultdict(list)

    for ev in events:
        if ev.role_type == RoleType.PRODUCER:
            continue
        preds = extract_predicates(ev, catalog_map)
        seen_tables_in_ev: set[str] = set()
        for p in preds:
            pred_buckets[(p.table_name, p.column_name)].append(p)
            seen_tables_in_ev.add(p.table_name)
        for t in seen_tables_in_ev:
            table_consumer_events[t].append(ev)

    recommendations: list[PartitionRecommendation] = []
    for canonical, meta in sorted(catalog_map.items()):
        # Skip dead zombie tables (better to delete them than optimize them)
        node = node_map.get(canonical)
        if node and node.is_zombie:
            continue
        if meta.layer == "raw":
            continue

        evs = table_consumer_events.get(canonical, [])
        if not evs:
            continue

        # Compute pruning failure rate across queries with partition telemetry or missing partition keys
        pruning_samples: list[float] = []
        total_affected_bytes = 0
        total_affected_cost = 0.0
        for ev in evs:
            total_affected_bytes += ev.bytes_scanned
            total_affected_cost += ev.estimated_cost_usd
            if ev.partitions_total and ev.partitions_total > 0 and ev.partitions_scanned is not None:
                pruning_samples.append(ev.partitions_scanned / ev.partitions_total)
            elif not meta.partition_keys and not meta.cluster_keys:
                pruning_samples.append(1.0)

        avg_scan_ratio = sum(pruning_samples) / len(pruning_samples) if pruning_samples else 0.0

        # Build column predicate stats
        col_meta_map = {c.name.lower(): c for c in meta.columns}
        col_stats: list[PredicateStat] = []
        for (tbl, col_name), plist in pred_buckets.items():
            if tbl != canonical:
                continue
            col_info = col_meta_map.get(col_name)
            distinct_cnt = col_info.distinct_count if col_info else None
            op_counts: dict[str, int] = defaultdict(int)
            for p in plist:
                op_counts[p.operator] += 1
            dominant_op = max(op_counts.items(), key=lambda x: x[1])[0]

            sargable_n = sum(1 for p in plist if p.sargable)
            non_sargable_n = len(plist) - sargable_n
            b_sum = sum(p.bytes_scanned for p in plist)
            ms_sum = sum(p.execution_time_ms for p in plist)

            role = "none"
            if col_info and _is_date_or_time_type(col_info.data_type):
                role = "partition"
            elif distinct_cnt is not None and distinct_cnt <= 25:
                role = "partition"
            else:
                role = "cluster"

            col_stats.append(
                PredicateStat(
                    column_name=col_name,
                    operator=dominant_op,
                    query_count=len(plist),
                    total_bytes_scanned=b_sum,
                    total_exec_ms=round(ms_sum, 2),
                    sargable_count=sargable_n,
                    non_sargable_count=non_sargable_n,
                    distinct_count=distinct_cnt,
                    recommended_role=role,
                )
            )

        col_stats.sort(key=lambda s: s.total_bytes_scanned, reverse=True)
        if not col_stats:
            continue

        rec_partitions = [s.column_name for s in col_stats if s.recommended_role == "partition"][:1]
        rec_clusters = [
            s.column_name
            for s in col_stats
            if s.column_name not in rec_partitions and s.recommended_role in ("cluster", "partition")
        ][:2]

        # Skip if current layout already matches recommendations AND pruning is healthy (<40% scan ratio)
        already_optimal = (
            set(rec_partitions).issubset(set(meta.partition_keys))
            and set(rec_clusters).issubset(set(meta.cluster_keys))
            and avg_scan_ratio < 0.45
        )
        if already_optimal or avg_scan_ratio < 0.45:
            continue

        # Conservative estimate: pruning reduces scanned bytes by 55%-72% on selective filters
        reduction_factor = min(0.72, max(0.40, avg_scan_ratio * 0.70))
        est_savings = round(total_affected_cost * reduction_factor, 2)

        rationale_parts = [
            f"Queries scan {avg_scan_ratio * 100:.0f}% of partitions on average despite selective WHERE filters."
        ]
        if rec_partitions:
            rationale_parts.append(f"Partition by `{', '.join(rec_partitions)}` to prune cold time/region slices.")
        if rec_clusters:
            rationale_parts.append(f"Cluster/sort by `{', '.join(rec_clusters)}` to tighten Parquet row-group zone maps.")

        recommendations.append(
            PartitionRecommendation(
                table_name=canonical,
                row_count=meta.row_count,
                size_bytes=meta.size_bytes,
                current_partition_keys=meta.partition_keys,
                current_cluster_keys=meta.cluster_keys,
                recommended_partition_keys=rec_partitions,
                recommended_cluster_keys=rec_clusters,
                pruning_failure_rate=round(avg_scan_ratio, 3),
                affected_queries=len(evs),
                affected_bytes_scanned=total_affected_bytes,
                estimated_monthly_savings_usd=est_savings,
                rationale=" ".join(rationale_parts),
                predicate_stats=col_stats[:5],
            )
        )

    recommendations.sort(key=lambda r: r.estimated_monthly_savings_usd, reverse=True)
    return recommendations
