"""Live read-only warehouse connectors (Postgres pg_stat_statements, Snowflake, BigQuery)."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ledger.ingest.collectors import DEFAULT_COST_PER_TB_USD, DEFAULT_SNOWFLAKE_CREDIT_USD, classify_role
from ledger.models import ColumnInfo, QueryEvent, TableMetadata


def pull_postgres_live(
    dsn: str,
    out_dir: Path,
    *,
    limit: int = 2000,
    schemas: tuple[str, ...] = ("public", "analytics", "staging", "raw"),
) -> dict[str, Any]:
    """Pull real pg_stat_statements + table/column metadata from a live Postgres database."""
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "psycopg is required for live Postgres ingestion. Install with: pip install 'costgraft[postgres]'"
        ) from exc

    out_dir.mkdir(parents=True, exist_ok=True)
    events: list[QueryEvent] = []
    catalog: list[TableMetadata] = []
    now = datetime.now(timezone.utc)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            # 1. Pull table sizes & column metadata
            cur.execute(
                """
                SELECT
                    n.nspname AS table_schema,
                    c.relname AS table_name,
                    pg_total_relation_size(c.oid) AS size_bytes,
                    COALESCE(s.n_live_tup, c.reltuples::bigint, 0) AS row_count
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
                WHERE c.relkind IN ('r', 'p', 'm')
                  AND n.nspname = ANY(%s)
                ORDER BY 1, 2
                """,
                (list(schemas),),
            )
            table_rows = cur.fetchall()

            cur.execute(
                """
                SELECT table_schema, table_name, column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = ANY(%s)
                ORDER BY table_schema, table_name, ordinal_position
                """,
                (list(schemas),),
            )
            cols_by_tbl: dict[str, list[ColumnInfo]] = {}
            for sch, tbl, col, dtype in cur.fetchall():
                key = f"{sch}.{tbl}".lower()
                cols_by_tbl.setdefault(key, []).append(ColumnInfo(name=col, data_type=dtype.upper()))

            for sch, tbl, size_b, row_cnt in table_rows:
                canonical = f"{sch}.{tbl}".lower()
                layer = "staging" if tbl.startswith("stg_") else ("raw" if sch == "raw" else "mart")
                size_bytes = int(size_b or 0)
                catalog.append(
                    TableMetadata(
                        table_name=canonical,
                        layer=layer,
                        format="postgres_heap",
                        row_count=max(int(row_cnt or 0), 0),
                        size_bytes=size_bytes,
                        columns=cols_by_tbl.get(canonical, []),
                        monthly_storage_cost_usd=round((size_bytes / (1024**3)) * 0.115, 2),
                    )
                )

            # 2. Pull pg_stat_statements
            cur.execute(
                """
                SELECT
                    s.queryid::text,
                    s.query,
                    COALESCE(r.rolname, 'pg_user') AS usename,
                    s.calls,
                    s.total_exec_time,
                    s.shared_blks_read,
                    s.shared_blks_hit
                FROM pg_stat_statements s
                LEFT JOIN pg_roles r ON r.oid = s.userid
                WHERE s.query IS NOT NULL
                  AND s.query NOT ILIKE '%%pg_stat_statements%%'
                ORDER BY s.total_exec_time DESC
                LIMIT %s
                """,
                (limit,),
            )
            for qid, sql_txt, usename, calls, total_ms, blks_read, blks_hit in cur.fetchall():
                bytes_scanned = int((blks_read or 0) + (blks_hit or 0)) * 8192
                exec_ms = float(total_ms or 0.0)
                est_cost = round(max((bytes_scanned / (1024**4)) * DEFAULT_COST_PER_TB_USD, (exec_ms / 1000.0) * 0.0005), 6)
                events.append(
                    QueryEvent(
                        query_id=f"pg_{qid}",
                        dialect="postgres",
                        sql=sql_txt,
                        user_name=usename,
                        role_type=classify_role(usename, None, sql_txt),
                        warehouse_name="postgres_live",
                        timestamp=now,
                        execution_time_ms=exec_ms,
                        bytes_scanned=bytes_scanned,
                        estimated_cost_usd=est_cost,
                    )
                )

    catalog_path = out_dir / "table_catalog.json"
    query_log_path = out_dir / "query_history.jsonl"
    catalog_path.write_text(json.dumps([t.model_dump(mode="json") for t in catalog], indent=2), encoding="utf-8")
    with query_log_path.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(ev.model_dump_json() + "\n")

    return {
        "source": "postgres",
        "catalog_path": str(catalog_path),
        "query_log_path": str(query_log_path),
        "tables": len(catalog),
        "queries": len(events),
    }


def pull_snowflake_live(
    out_dir: Path,
    *,
    account: str | None = None,
    user: str | None = None,
    password: str | None = None,
    role: str = "ACCOUNTADMIN",
    warehouse: str = "COMPUTE_WH",
    database: str = "ANALYTICS",
    lookback_days: int = 30,
    limit: int = 5000,
) -> dict[str, Any]:
    """Pull real SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY + TABLES metadata (read-only)."""
    try:
        import snowflake.connector  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "snowflake-connector-python is required. Install with: pip install 'costgraft[snowflake]'"
        ) from exc

    out_dir.mkdir(parents=True, exist_ok=True)
    conn = snowflake.connector.connect(
        account=account or os.environ["SNOWFLAKE_ACCOUNT"],
        user=user or os.environ["SNOWFLAKE_USER"],
        password=password or os.environ["SNOWFLAKE_PASSWORD"],
        role=role,
        warehouse=warehouse,
        database=database,
    )
    events: list[QueryEvent] = []
    catalog: list[TableMetadata] = []
    try:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT TABLE_SCHEMA, TABLE_NAME, ROW_COUNT, BYTES, CLUSTERING_KEY
            FROM {database}.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
              AND TABLE_SCHEMA != 'INFORMATION_SCHEMA'
            """
        )
        for sch, tbl, row_cnt, b_sz, clust_key in cur.fetchall():
            canon = f"{sch}.{tbl}".lower()
            sz = int(b_sz or 0)
            clust_cols = [c.strip().lower() for c in str(clust_key or "").replace("LINEAR(", "").replace(")", "").split(",") if c.strip()]
            catalog.append(
                TableMetadata(
                    table_name=canon,
                    layer="staging" if tbl.lower().startswith("stg_") else "mart",
                    format="snowflake_micro_partition",
                    row_count=int(row_cnt or 0),
                    size_bytes=sz,
                    cluster_keys=clust_cols,
                    monthly_storage_cost_usd=round((sz / (1024**3)) * 0.023, 2),
                )
            )

        cur.execute(
            f"""
            SELECT QUERY_ID, QUERY_TEXT, USER_NAME, ROLE_NAME, WAREHOUSE_NAME,
                   START_TIME, TOTAL_ELAPSED_TIME, BYTES_SCANNED,
                   PARTITIONS_SCANNED, PARTITIONS_TOTAL, CREDITS_USED_CLOUD_SERVICES
            FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
            WHERE START_TIME >= DATEADD('day', -{int(lookback_days)}, CURRENT_TIMESTAMP())
              AND EXECUTION_STATUS = 'SUCCESS'
            ORDER BY START_TIME DESC
            LIMIT {int(limit)}
            """
        )
        for qid, sql_txt, uname, rname, wh, ts, ms, b_scan, p_scan, p_tot, credits_cs in cur.fetchall():
            if not sql_txt:
                continue
            bytes_scanned = int(b_scan or 0)
            exec_ms = float(ms or 0.0)
            cost_usd = (float(credits_cs or 0.0) * DEFAULT_SNOWFLAKE_CREDIT_USD) or (
                (bytes_scanned / (1024**4)) * DEFAULT_COST_PER_TB_USD
            )
            events.append(
                QueryEvent(
                    query_id=str(qid),
                    dialect="snowflake",
                    sql=sql_txt,
                    user_name=str(uname or "unknown"),
                    role_type=classify_role(str(uname or ""), str(rname or ""), sql_txt),
                    warehouse_name=str(wh or warehouse),
                    timestamp=ts if isinstance(ts, datetime) else datetime.now(timezone.utc),
                    execution_time_ms=exec_ms,
                    bytes_scanned=bytes_scanned,
                    partitions_scanned=int(p_scan) if p_scan is not None else None,
                    partitions_total=int(p_tot) if p_tot is not None else None,
                    estimated_cost_usd=round(cost_usd, 6),
                )
            )
    finally:
        conn.close()

    catalog_path = out_dir / "table_catalog.json"
    query_log_path = out_dir / "query_history.jsonl"
    catalog_path.write_text(json.dumps([t.model_dump(mode="json") for t in catalog], indent=2), encoding="utf-8")
    with query_log_path.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(ev.model_dump_json() + "\n")

    return {
        "source": "snowflake",
        "catalog_path": str(catalog_path),
        "query_log_path": str(query_log_path),
        "tables": len(catalog),
        "queries": len(events),
    }


def pull_bigquery_live(
    project: str,
    out_dir: Path,
    *,
    region: str = "region-us",
    lookback_days: int = 30,
    limit: int = 5000,
) -> dict[str, Any]:
    """Pull real BigQuery INFORMATION_SCHEMA.JOBS metadata (read-only)."""
    try:
        from google.cloud import bigquery  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "google-cloud-bigquery is required. Install with: pip install 'costgraft[bigquery]'"
        ) from exc

    out_dir.mkdir(parents=True, exist_ok=True)
    client = bigquery.Client(project=project)
    sql = f"""
    SELECT
        job_id,
        query,
        user_email,
        creation_time,
        total_bytes_billed,
        total_slot_ms,
        TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS elapsed_ms
    FROM `{project}.{region}.INFORMATION_SCHEMA.JOBS`
    WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(lookback_days)} DAY)
      AND state = 'DONE'
      AND error_result IS NULL
      AND query IS NOT NULL
    ORDER BY creation_time DESC
    LIMIT {int(limit)}
    """
    events: list[QueryEvent] = []
    for row in client.query(sql).result():
        bytes_billed = int(row["total_bytes_billed"] or 0)
        qtxt = row["query"]
        uemail = row["user_email"] or "unknown"
        events.append(
            QueryEvent(
                query_id=str(row["job_id"]),
                dialect="bigquery",
                sql=qtxt,
                user_name=uemail,
                role_type=classify_role(uemail, None, qtxt),
                warehouse_name=f"bigquery_{region}",
                timestamp=row["creation_time"] or datetime.now(timezone.utc),
                execution_time_ms=float(row["elapsed_ms"] or 0.0),
                bytes_scanned=bytes_billed,
                estimated_cost_usd=round((bytes_billed / (1024**4)) * DEFAULT_COST_PER_TB_USD, 6),
            )
        )

    query_log_path = out_dir / "query_history.jsonl"
    with query_log_path.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(ev.model_dump_json() + "\n")

    return {
        "source": "bigquery",
        "query_log_path": str(query_log_path),
        "queries": len(events),
    }
