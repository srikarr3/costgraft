"""Core Pydantic domain models for Ledger FinOps."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class RoleType(str, Enum):
    PRODUCER = "producer"
    BI_CONSUMER = "bi_consumer"
    ANALYST = "analyst"
    UNKNOWN = "unknown"


class Severity(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class ColumnInfo(BaseModel):
    name: str
    data_type: str
    distinct_count: int | None = None
    null_fraction: float | None = None


class TableMetadata(BaseModel):
    table_name: str
    layer: str = "unknown"  # raw, staging, intermediate, mart
    format: str = "parquet"
    row_count: int = 0
    size_bytes: int = 0
    columns: list[ColumnInfo] = Field(default_factory=list)
    partition_keys: list[str] = Field(default_factory=list)
    cluster_keys: list[str] = Field(default_factory=list)
    materialization: str = "table"
    dbt_model_path: str | None = None
    schedule_cron: str | None = None
    daily_runs: float = 0.0
    monthly_storage_cost_usd: float = 0.0


class QueryEvent(BaseModel):
    query_id: str
    dialect: str = "duckdb"
    sql: str
    user_name: str = "unknown"
    role_type: RoleType = RoleType.UNKNOWN
    warehouse_name: str = "compute_wh"
    timestamp: datetime
    execution_time_ms: float = 0.0
    bytes_scanned: int = 0
    partitions_scanned: int | None = None
    partitions_total: int | None = None
    estimated_cost_usd: float = 0.0
    target_table: str | None = None
    referenced_tables: list[str] = Field(default_factory=list)


class AntiPatternFinding(BaseModel):
    rule_id: str
    severity: Severity
    query_id: str
    user_name: str = "unknown"
    table_name: str | None = None
    column_name: str | None = None
    title: str
    description: str
    wasted_bytes_est: int = 0
    monthly_cost_impact_usd: float = 0.0
    original_snippet: str
    suggested_rewrite: str | None = None


class ColumnLineageEdge(BaseModel):
    source_table: str
    source_column: str
    target_table: str
    target_column: str
    transform_kind: str = "direct"  # direct, aggregate, filter, expression
    query_id: str | None = None


class TableLineageEdge(BaseModel):
    source_table: str
    target_table: str
    edge_type: str = "model_dependency"  # model_dependency, query_read
    bytes_flowed: int = 0


class TableLineageNode(BaseModel):
    table_name: str
    layer: str = "unknown"
    size_bytes: int = 0
    row_count: int = 0
    partition_keys: list[str] = Field(default_factory=list)
    cluster_keys: list[str] = Field(default_factory=list)
    direct_consumer_reads_30d: int = 0
    downstream_active_reads_30d: int = 0
    producer_runs_30d: int = 0
    producer_monthly_cost_usd: float = 0.0
    consumer_query_cost_usd: float = 0.0
    storage_monthly_cost_usd: float = 0.0
    last_consumer_read: datetime | None = None
    is_zombie: bool = False
    zombie_reason: str | None = None
    zombie_savings_monthly_usd: float = 0.0


class PredicateStat(BaseModel):
    column_name: str
    operator: str
    query_count: int
    total_bytes_scanned: int
    total_exec_ms: float
    sargable_count: int
    non_sargable_count: int
    distinct_count: int | None = None
    recommended_role: str = "none"  # partition, cluster, none


class PartitionRecommendation(BaseModel):
    table_name: str
    row_count: int = 0
    size_bytes: int = 0
    current_partition_keys: list[str] = Field(default_factory=list)
    current_cluster_keys: list[str] = Field(default_factory=list)
    recommended_partition_keys: list[str] = Field(default_factory=list)
    recommended_cluster_keys: list[str] = Field(default_factory=list)
    pruning_failure_rate: float = 0.0
    affected_queries: int = 0
    affected_bytes_scanned: int = 0
    estimated_monthly_savings_usd: float = 0.0
    rationale: str = ""
    predicate_stats: list[PredicateStat] = Field(default_factory=list)


class PatchProposal(BaseModel):
    patch_id: str
    category: str  # zombie_deprecation, partition_cluster, query_rewrite
    title: str
    target_file: str
    table_name: str | None = None
    estimated_monthly_savings_usd: float = 0.0
    unified_diff: str
    applied: bool = False


class BenchmarkResult(BaseModel):
    table_name: str
    query_sql: str
    before_layout: str
    after_layout: str
    before_size_bytes: int
    after_size_bytes: int
    before_exec_ms: float
    after_exec_ms: float
    before_bytes_scanned: int = 0
    after_bytes_scanned: int = 0
    before_rows_scanned: int | None = None
    after_rows_scanned: int | None = None
    before_row_groups_total: int = 0
    before_row_groups_scanned: int = 0
    after_row_groups_total: int = 0
    after_row_groups_scanned: int = 0
    after_row_groups_pruned_est: int = 0
    speedup_factor: float = 1.0
    scan_reduction_pct: float = 0.0


class ExecutiveSummary(BaseModel):
    total_tables_analyzed: int
    total_queries_analyzed: int
    total_monthly_spend_usd: float
    total_estimated_monthly_savings_usd: float
    savings_pct: float
    zombie_table_count: int
    zombie_monthly_savings_usd: float
    partition_issue_count: int
    partition_monthly_savings_usd: float
    antipattern_count: int
    antipattern_monthly_savings_usd: float
    patch_count: int


class FinOpsReport(BaseModel):
    generated_at: datetime
    lookback_days: int = 30
    cost_per_tb_scanned_usd: float = 5.0
    summary: ExecutiveSummary
    tables: list[TableLineageNode] = Field(default_factory=list)
    table_edges: list[TableLineageEdge] = Field(default_factory=list)
    column_lineage: list[ColumnLineageEdge] = Field(default_factory=list)
    anti_patterns: list[AntiPatternFinding] = Field(default_factory=list)
    partition_recommendations: list[PartitionRecommendation] = Field(default_factory=list)
    patches: list[PatchProposal] = Field(default_factory=list)
    benchmarks: list[BenchmarkResult] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
