"""Tests for multi-dialect collectors, transitive zombie detection, and FastAPI endpoints."""

import json
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from ledger.api.app import create_app
from ledger.detectors.partitioning import analyze_partitioning
from ledger.detectors.zombies import detect_zombies_and_build_nodes
from ledger.ingest.collectors import load_bigquery_jobs, load_postgres_stat_statements, load_snowflake_query_history
from ledger.models import (
    ColumnInfo,
    ExecutiveSummary,
    FinOpsReport,
    QueryEvent,
    RoleType,
    TableLineageEdge,
    TableMetadata,
)


def test_multi_dialect_collectors(tmp_path: Path) -> None:
    sf_csv = tmp_path / "snowflake.csv"
    sf_csv.write_text(
        "QUERY_ID,QUERY_TEXT,USER_NAME,ROLE_NAME,WAREHOUSE_NAME,START_TIME,TOTAL_ELAPSED_TIME,BYTES_SCANNED,PARTITIONS_SCANNED,PARTITIONS_TOTAL,CREDITS_USED_CLOUD_SERVICES\n"
        'q1,"SELECT * FROM analytics.fct_orders",looker_bi,BI_ROLE,BI_WH,2026-12-01T10:00:00Z,2500,1073741824,100,100,0.02\n',
        encoding="utf-8",
    )
    sf_events = load_snowflake_query_history(sf_csv)
    assert len(sf_events) == 1
    assert sf_events[0].role_type == RoleType.BI_CONSUMER
    assert sf_events[0].partitions_scanned == 100

    bq_json = tmp_path / "bigquery.json"
    bq_json.write_text(
        json.dumps(
            [
                {
                    "job_id": "bq1",
                    "query": "SELECT order_id FROM analytics.fct_orders WHERE order_date = '2026-12-01'",
                    "user_email": "dbt_runner@acme.com",
                    "total_bytes_billed": 5_000_000_000,
                    "total_slot_ms": 120_000,
                    "creation_time": "2026-12-01T10:00:00Z",
                    "destination_table": {"dataset_id": "analytics", "table_id": "fct_orders"},
                }
            ]
        ),
        encoding="utf-8",
    )
    bq_events = load_bigquery_jobs(bq_json)
    assert len(bq_events) == 1
    assert bq_events[0].role_type == RoleType.PRODUCER
    assert bq_events[0].target_table == "analytics.fct_orders"

    pg_jsonl = tmp_path / "pg_stat.jsonl"
    pg_jsonl.write_text(
        json.dumps(
            {
                "queryid": "12345",
                "query": "SELECT * FROM analytics.fct_orders",
                "usename": "analyst_bob",
                "calls": 10,
                "total_exec_time": 4200.0,
                "shared_blks_read": 1000,
                "shared_blks_hit": 500,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    pg_events = load_postgres_stat_statements(pg_jsonl)
    assert len(pg_events) == 1
    assert pg_events[0].bytes_scanned == 1500 * 8192
    assert pg_events[0].role_type == RoleType.ANALYST


def test_transitive_zombie_subgraph_detection() -> None:
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    cat = {
        "staging.stg_live": TableMetadata(table_name="staging.stg_live", layer="staging", daily_runs=1),
        "analytics.mart_live": TableMetadata(table_name="analytics.mart_live", layer="mart", daily_runs=1),
        "staging.stg_dead": TableMetadata(table_name="staging.stg_dead", layer="staging", daily_runs=1),
        "analytics.mart_dead": TableMetadata(table_name="analytics.mart_dead", layer="mart", daily_runs=1),
    }
    edges = [
        TableLineageEdge(source_table="staging.stg_live", target_table="analytics.mart_live"),
        TableLineageEdge(source_table="staging.stg_dead", target_table="analytics.mart_dead"),
    ]
    events = [
        # Producer rebuilds all 4 tables
        QueryEvent(query_id="p1", sql="CREATE TABLE staging.stg_live AS SELECT 1", user_name="dbt", role_type=RoleType.PRODUCER, timestamp=now, target_table="staging.stg_live", estimated_cost_usd=10.0),
        QueryEvent(query_id="p2", sql="CREATE TABLE analytics.mart_live AS SELECT * FROM staging.stg_live", user_name="dbt", role_type=RoleType.PRODUCER, timestamp=now, target_table="analytics.mart_live", estimated_cost_usd=20.0),
        QueryEvent(query_id="p3", sql="CREATE TABLE staging.stg_dead AS SELECT 1", user_name="dbt", role_type=RoleType.PRODUCER, timestamp=now, target_table="staging.stg_dead", estimated_cost_usd=15.0),
        QueryEvent(query_id="p4", sql="CREATE TABLE analytics.mart_dead AS SELECT * FROM staging.stg_dead", user_name="dbt", role_type=RoleType.PRODUCER, timestamp=now, target_table="analytics.mart_dead", estimated_cost_usd=25.0),
        # Consumer ONLY reads analytics.mart_live (not stg_live directly, and neither dead table)
        QueryEvent(query_id="c1", sql="SELECT * FROM analytics.mart_live", user_name="looker_bi", role_type=RoleType.BI_CONSUMER, timestamp=now, estimated_cost_usd=1.0),
    ]
    nodes = detect_zombies_and_build_nodes(cat, events, edges, lookback_days=30, reference_time=now)
    by_name = {n.table_name: n for n in nodes}
    assert by_name["analytics.mart_live"].is_zombie is False
    assert by_name["staging.stg_live"].is_zombie is False  # Kept alive via downstream active reads!
    assert by_name["analytics.mart_dead"].is_zombie is True
    assert by_name["staging.stg_dead"].is_zombie is True  # Caught as transitive zombie!


def test_partition_recommender_and_api() -> None:
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    cat = {
        "analytics.fct_orders": TableMetadata(
            table_name="analytics.fct_orders",
            layer="mart",
            row_count=100_000,
            size_bytes=50 * 1024**3,
            columns=[
                ColumnInfo(name="order_date", data_type="DATE", distinct_count=180),
                ColumnInfo(name="tenant_id", data_type="VARCHAR", distinct_count=50),
            ],
        )
    }
    events = [
        QueryEvent(
            query_id="c1",
            sql="SELECT tenant_id, COUNT(*) FROM analytics.fct_orders WHERE order_date >= '2026-11-01' AND tenant_id = 't1' GROUP BY 1",
            user_name="looker_bi",
            role_type=RoleType.BI_CONSUMER,
            timestamp=now,
            bytes_scanned=40 * 1024**3,
            partitions_scanned=500,
            partitions_total=500,
            estimated_cost_usd=2.0,
        )
    ]
    nodes = detect_zombies_and_build_nodes(cat, events, [], reference_time=now)
    recs = analyze_partitioning(cat, events, nodes)
    assert len(recs) == 1
    assert recs[0].recommended_partition_keys == ["order_date"]
    assert "tenant_id" in recs[0].recommended_cluster_keys

    report = FinOpsReport(
        generated_at=now,
        summary=ExecutiveSummary(
            total_tables_analyzed=1,
            total_queries_analyzed=1,
            total_monthly_spend_usd=100.0,
            total_estimated_monthly_savings_usd=50.0,
            savings_pct=50.0,
            zombie_table_count=0,
            zombie_monthly_savings_usd=0.0,
            partition_issue_count=1,
            partition_monthly_savings_usd=50.0,
            antipattern_count=0,
            antipattern_monthly_savings_usd=0.0,
            patch_count=0,
        ),
        tables=nodes,
        partition_recommendations=recs,
    )
    client = TestClient(create_app(report))
    assert client.get("/health").status_code == 200
    assert client.get("/api/report").status_code == 200
    assert "Ledger" in client.get("/").text
