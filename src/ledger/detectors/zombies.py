"""Transitive zombie table & dead mart subgraph detector."""

from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from ledger.analyzer.ast_rules import extract_referenced_tables, extract_target_table
from ledger.models import QueryEvent, RoleType, TableLineageEdge, TableLineageNode, TableMetadata


def detect_zombies_and_build_nodes(
    catalog_map: dict[str, TableMetadata],
    events: list[QueryEvent],
    table_edges: list[TableLineageEdge],
    *,
    lookback_days: int = 30,
    reference_time: datetime | None = None,
) -> list[TableLineageNode]:
    """Build TableLineageNode cost/usage metrics and flag transitive zombie tables."""
    now = reference_time or (max((e.timestamp for e in events), default=datetime.now(timezone.utc)))
    cutoff = now - timedelta(days=lookback_days)
    catalog_names = set(catalog_map.keys())

    producer_runs: dict[str, int] = defaultdict(int)
    producer_cost: dict[str, float] = defaultdict(float)
    consumer_reads: dict[str, int] = defaultdict(int)
    consumer_cost: dict[str, float] = defaultdict(float)
    last_consumer_read: dict[str, datetime] = {}

    for ev in events:
        if ev.timestamp < cutoff:
            continue
        if ev.role_type == RoleType.PRODUCER:
            tgt = (ev.target_table or extract_target_table(ev.sql, ev.dialect, catalog_names) or "").lower()
            if tgt and tgt in catalog_map:
                producer_runs[tgt] += 1
                producer_cost[tgt] += ev.estimated_cost_usd
        elif ev.role_type in (RoleType.BI_CONSUMER, RoleType.ANALYST):
            refs = ev.referenced_tables or extract_referenced_tables(ev.sql, ev.dialect, catalog_names)
            for ref in refs:
                if ref in catalog_map:
                    consumer_reads[ref] += 1
                    consumer_cost[ref] += ev.estimated_cost_usd / max(len(refs), 1)
                    prev = last_consumer_read.get(ref)
                    if prev is None or ev.timestamp > prev:
                        last_consumer_read[ref] = ev.timestamp

    # Build model_dependency adjacency list (source -> downstream targets)
    downstream_adj: dict[str, set[str]] = defaultdict(set)
    for edge in table_edges:
        if edge.edge_type == "model_dependency":
            downstream_adj[edge.source_table.lower()].add(edge.target_table.lower())

    def downstream_consumer_reads(start_table: str) -> int:
        visited: set[str] = set()
        queue: deque[str] = deque(downstream_adj.get(start_table, set()))
        total = 0
        while queue:
            nxt = queue.popleft()
            if nxt in visited:
                continue
            visited.add(nxt)
            total += consumer_reads.get(nxt, 0)
            for child in downstream_adj.get(nxt, set()):
                if child not in visited:
                    queue.append(child)
        return total

    nodes: list[TableLineageNode] = []
    for canonical, meta in sorted(catalog_map.items()):
        direct_reads = consumer_reads.get(canonical, 0)
        ds_reads = downstream_consumer_reads(canonical)
        prod_runs = producer_runs.get(canonical, 0)
        prod_cost = round(producer_cost.get(canonical, 0.0), 2)
        cons_cost = round(consumer_cost.get(canonical, 0.0), 2)
        stor_cost = round(meta.monthly_storage_cost_usd, 2)

        is_zombie = False
        reason: str | None = None
        savings = 0.0

        # Non-raw materialized models that are actively built/stored but have 0 direct AND 0 downstream active reads
        if meta.layer != "raw" and direct_reads == 0 and ds_reads == 0 and (prod_runs > 0 or meta.daily_runs > 0):
            is_zombie = True
            downstream_names = sorted(downstream_adj.get(canonical, set()))
            if downstream_names:
                reason = (
                    f"Transitive zombie: 0 direct reads and only feeds dead downstream table(s) "
                    f"({', '.join(downstream_names)}) over {lookback_days}d, while rebuilt {prod_runs}x."
                )
            else:
                reason = (
                    f"Dead mart: 0 BI/analyst reads in {lookback_days}d, "
                    f"yet rebuilt {prod_runs}x/mo by scheduled pipelines."
                )
            savings = round(prod_cost + stor_cost, 2)

        nodes.append(
            TableLineageNode(
                table_name=canonical,
                layer=meta.layer,
                size_bytes=meta.size_bytes,
                row_count=meta.row_count,
                partition_keys=meta.partition_keys,
                cluster_keys=meta.cluster_keys,
                direct_consumer_reads_30d=direct_reads,
                downstream_active_reads_30d=ds_reads,
                producer_runs_30d=prod_runs,
                producer_monthly_cost_usd=prod_cost,
                consumer_query_cost_usd=cons_cost,
                storage_monthly_cost_usd=stor_cost,
                last_consumer_read=last_consumer_read.get(canonical),
                is_zombie=is_zombie,
                zombie_reason=reason,
                zombie_savings_monthly_usd=savings,
            )
        )

    nodes.sort(key=lambda n: (not n.is_zombie, -(n.producer_monthly_cost_usd + n.consumer_query_cost_usd)))
    return nodes
