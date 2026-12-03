"""End-to-end demo warehouse generator: real DuckDB + Parquet lake + dbt project + query logs."""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import yaml

from ledger.ingest.dbt_loader import load_dbt_project
from ledger.models import ColumnInfo, QueryEvent, RoleType, TableMetadata


def build_demo_workspace(
    workspace_dir: Path,
    *,
    num_events: int = 250_000,
    num_orders: int = 120_000,
    num_customers: int = 15_000,
    num_legacy_clicks: int = 100_000,
    seed: int = 42,
) -> dict[str, Any]:
    """Create a real DuckDB + Parquet warehouse, dbt project, and 30-day workload logs."""
    rng = random.Random(seed)
    workspace_dir.mkdir(parents=True, exist_ok=True)
    lake_dir = workspace_dir / "lake"
    lake_dir.mkdir(parents=True, exist_ok=True)
    dbt_dir = workspace_dir / "dbt_project"
    profiles_dir = workspace_dir / "duckdb_profiles"
    profiles_dir.mkdir(parents=True, exist_ok=True)

    _write_demo_dbt_project(dbt_dir)
    db_path = workspace_dir / "warehouse.duckdb"
    if db_path.exists():
        db_path.unlink()

    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        con.execute("CREATE SCHEMA IF NOT EXISTS staging;")
        con.execute("CREATE SCHEMA IF NOT EXISTS analytics;")

        # 1. Generate realistic raw tables and export to unpartitioned, unsorted Parquet files
        # Using DuckDB native generation makes 250k+ rows in ~0.5s.
        con.execute(
            f"""
            CREATE TABLE raw.raw_customers AS
            SELECT
                i AS customer_id,
                'tenant_' || (1 + (i % 50)) AS tenant_id,
                CASE i % 6
                    WHEN 0 THEN 'US'
                    WHEN 1 THEN 'DE'
                    WHEN 2 THEN 'GB'
                    WHEN 3 THEN 'IN'
                    WHEN 4 THEN 'CA'
                    ELSE 'FR'
                END AS country,
                CASE i % 4
                    WHEN 0 THEN 'enterprise'
                    WHEN 1 THEN 'growth'
                    WHEN 2 THEN 'starter'
                    ELSE 'free'
                END AS plan_tier,
                'user_' || i || '@example.com' AS email,
                DATE '2024-01-01' + CAST((i % 700) AS INTEGER) AS signup_date
            FROM range(1, {num_customers + 1}) t(i);
            """
        )

        # Intentionally shuffle raw_orders so Parquet row groups are NOT clustered by order_date or tenant_id
        con.execute(
            f"""
            CREATE TABLE raw.raw_orders AS
            SELECT
                i AS order_id,
                1 + ((i * 7919) % {num_customers}) AS customer_id,
                'tenant_' || (1 + ((i * 31) % 50)) AS tenant_id,
                DATE '2025-06-01' + CAST(((i * 17) % 180) AS INTEGER) AS order_date,
                CASE i % 5
                    WHEN 0 THEN 'completed'
                    WHEN 1 THEN 'completed'
                    WHEN 2 THEN 'completed'
                    WHEN 3 THEN 'refunded'
                    ELSE 'pending'
                END AS status,
                ROUND(15.0 + ((i * 97) % 950) + ((i % 99) / 100.0), 2) AS amount_usd,
                CASE i % 6
                    WHEN 0 THEN 'US'
                    WHEN 1 THEN 'DE'
                    WHEN 2 THEN 'GB'
                    WHEN 3 THEN 'IN'
                    WHEN 4 THEN 'CA'
                    ELSE 'FR'
                END AS country,
                'sku_' || (i % 200) AS sku_id,
                'promo_' || (i % 25) AS promo_code,
                'notes_payload_' || repeat(chr(CAST(65 + (i % 26) AS INTEGER)), 32) AS order_notes
            FROM range(1, {num_orders + 1}) t(i)
            ORDER BY hash(i);
            """
        )

        # Intentionally unpartitioned, unsorted events table (worst-case Parquet row-group pruning!)
        con.execute(
            f"""
            CREATE TABLE raw.raw_events AS
            SELECT
                i AS event_id,
                1 + ((i * 3571) % {num_customers}) AS customer_id,
                'tenant_' || (1 + ((i * 19) % 50)) AS tenant_id,
                DATE '2025-06-01' + CAST(((i * 23) % 180) AS INTEGER) AS event_date,
                TIMESTAMP '2025-06-01 00:00:00' + INTERVAL ((i * 23) % 180) DAY + INTERVAL (i % 86400) SECOND AS event_ts,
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
                'sess_' || (i % 45000) AS session_id,
                'ua_chrome_desktop_' || repeat(chr(CAST(97 + (i % 20) AS INTEGER)), 40) AS user_agent,
                '{{"source":"web","campaign":"q4"}}' AS properties_json
            FROM range(1, {num_events + 1}) t(i)
            ORDER BY hash(i * 13);
            """
        )

        con.execute(
            f"""
            CREATE TABLE raw.raw_legacy_clicks AS
            SELECT
                i AS click_id,
                1 + (i % {num_customers}) AS customer_id,
                DATE '2024-01-01' + CAST((i % 365) AS INTEGER) AS click_date,
                'ad_campaign_' || (i % 40) AS campaign_id,
                ROUND((i % 100) / 100.0, 2) AS attribution_weight
            FROM range(1, {num_legacy_clicks + 1}) t(i);
            """
        )

        # Export unpartitioned Parquet files with small row groups so pruning differences are measurable
        for tbl in ("raw_customers", "raw_orders", "raw_events", "raw_legacy_clicks"):
            pq_path = (lake_dir / f"{tbl}.parquet").as_posix()
            con.execute(f"COPY raw.{tbl} TO '{pq_path}' (FORMAT PARQUET, ROW_GROUP_SIZE 25000);")

        # 2. Materialize all dbt models in DuckDB and export marts to Parquet
        dbt_models = load_dbt_project(dbt_dir)
        build_order = [
            "staging.stg_customers",
            "staging.stg_orders",
            "staging.stg_events",
            "staging.stg_legacy_clicks",
            "analytics.dim_customers",
            "analytics.fct_orders",
            "analytics.fct_events_daily",
            "analytics.mart_legacy_cohort_2024",
            "analytics.rpt_unused_attribution",
        ]
        for canonical in build_order:
            spec = dbt_models[canonical]
            con.execute(f"CREATE OR REPLACE TABLE {canonical} AS {spec.resolved_sql};")
            pq_out = (lake_dir / f"{spec.model_name}.parquet").as_posix()
            con.execute(f"COPY {canonical} TO '{pq_out}' (FORMAT PARQUET, ROW_GROUP_SIZE 25000);")

        # 3. Execute real representative queries with DuckDB JSON profiling enabled
        sample_profile_queries = [
            (
                "bi_revenue_by_tenant",
                "looker_bi",
                "SELECT tenant_id, country, SUM(amount_usd) AS revenue FROM analytics.fct_orders WHERE order_date >= DATE '2025-11-01' AND order_date < DATE '2025-11-15' AND tenant_id = 'tenant_7' GROUP BY 1, 2;",
            ),
            (
                "analyst_select_star_events",
                "analyst_maya",
                "SELECT * FROM analytics.fct_events_daily WHERE YEAR(event_date) = 2025 AND tenant_id = 'tenant_3' LIMIT 500;",
            ),
            (
                "analyst_cross_join_oops",
                "analyst_dev",
                "SELECT o.order_id, c.country FROM analytics.fct_orders o CROSS JOIN analytics.dim_customers c LIMIT 200;",
            ),
        ]
        for qname, user_name, qsql in sample_profile_queries:
            prof_file = profiles_dir / f"{qname}.json"
            con.execute("PRAGMA enable_profiling = 'json';")
            con.execute(f"PRAGMA profiling_output = '{prof_file.as_posix()}';")
            con.execute(qsql).fetchall()
            con.execute("PRAGMA disable_profiling;")
            if prof_file.exists():
                prof_data = json.loads(prof_file.read_text(encoding="utf-8"))
                prof_data["sql"] = qsql
                prof_data["user_name"] = user_name
                prof_data["timestamp"] = datetime.now(timezone.utc).isoformat()
                prof_file.write_text(json.dumps(prof_data, indent=2), encoding="utf-8")

        # 4. Collect real table metadata from DuckDB + Parquet sizes
        tables_meta = _extract_table_metadata(con, lake_dir, dbt_models)
    finally:
        con.close()

    # Save catalog metadata JSON
    catalog_path = workspace_dir / "table_catalog.json"
    catalog_path.write_text(
        json.dumps([t.model_dump(mode="json") for t in tables_meta], indent=2),
        encoding="utf-8",
    )

    # 5. Generate realistic 30-day query history (JSONL + Snowflake CSV export)
    events = _generate_30d_query_history(dbt_models, rng)
    jsonl_path = workspace_dir / "query_history.jsonl"
    with jsonl_path.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(ev.model_dump_json() + "\n")

    sf_csv_path = workspace_dir / "snowflake_query_history.csv"
    _write_snowflake_csv(sf_csv_path, events)

    return {
        "workspace_dir": str(workspace_dir),
        "duckdb_path": str(db_path),
        "dbt_dir": str(dbt_dir),
        "catalog_path": str(catalog_path),
        "query_history_path": str(jsonl_path),
        "snowflake_csv_path": str(sf_csv_path),
        "duckdb_profiles_dir": str(profiles_dir),
        "table_count": len(tables_meta),
        "query_event_count": len(events),
    }


def _extract_table_metadata(
    con: duckdb.DuckDBPyConnection,
    lake_dir: Path,
    dbt_models: dict[str, Any],
) -> list[TableMetadata]:
    """Inspect DuckDB tables & Parquet file sizes into TableMetadata records."""
    # Scale multiplier so local demo Parquet MBs map cleanly to realistic warehouse TB/GB footprint
    # while keeping real local row counts and distinct counts accurate.
    scale_bytes_factor = {
        "raw.raw_events": 1800,
        "raw.raw_orders": 1400,
        "raw.raw_customers": 600,
        "raw.raw_legacy_clicks": 1500,
        "staging.stg_events": 1600,
        "staging.stg_orders": 1200,
        "staging.stg_customers": 500,
        "staging.stg_legacy_clicks": 1400,
        "analytics.fct_events_daily": 1500,
        "analytics.fct_orders": 1300,
        "analytics.dim_customers": 500,
        "analytics.mart_legacy_cohort_2024": 1600,
        "analytics.rpt_unused_attribution": 1300,
    }
    rows = con.execute(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('raw', 'staging', 'analytics')
        ORDER BY table_schema, table_name
        """
    ).fetchall()

    metas: list[TableMetadata] = []
    for schema_name, table_name in rows:
        canonical = f"{schema_name}.{table_name}"
        row_count = int(con.execute(f"SELECT COUNT(*) FROM {canonical}").fetchone()[0])
        col_rows = con.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ?
            ORDER BY ordinal_position
            """,
            [schema_name, table_name],
        ).fetchall()
        cols: list[ColumnInfo] = []
        for col_name, dtype in col_rows:
            distinct_val = int(con.execute(f'SELECT COUNT(DISTINCT "{col_name}") FROM {canonical}').fetchone()[0])
            cols.append(ColumnInfo(name=col_name, data_type=dtype, distinct_count=distinct_val))

        pq_file = lake_dir / f"{table_name}.parquet"
        local_bytes = pq_file.stat().st_size if pq_file.exists() else row_count * 128
        warehouse_bytes = local_bytes * scale_bytes_factor.get(canonical, 1000)
        storage_cost = round((warehouse_bytes / (1024**3)) * 0.023, 2)  # $23/TB-month

        spec = dbt_models.get(canonical)
        metas.append(
            TableMetadata(
                table_name=canonical,
                layer=spec.layer if spec else "raw",
                format="parquet",
                row_count=row_count,
                size_bytes=warehouse_bytes,
                columns=cols,
                partition_keys=spec.partition_by if spec else [],
                cluster_keys=spec.cluster_by if spec else [],
                materialization=spec.materialization if spec else "table",
                dbt_model_path=str(spec.file_path) if spec else None,
                schedule_cron=spec.schedule_cron if spec else None,
                daily_runs=spec.daily_runs if spec else 0.0,
                monthly_storage_cost_usd=storage_cost,
            )
        )
    return metas


def _write_demo_dbt_project(dbt_dir: Path) -> None:
    """Create a realistic dbt project with live models, zombie marts, and unpartitioned facts."""
    (dbt_dir / "models" / "staging").mkdir(parents=True, exist_ok=True)
    (dbt_dir / "models" / "marts").mkdir(parents=True, exist_ok=True)

    (dbt_dir / "dbt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "acme_analytics",
                "version": "1.4.0",
                "schema": "analytics",
                "models": {
                    "acme_analytics": {
                        "staging": {"+materialized": "table"},
                        "marts": {"+materialized": "table"},
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    (dbt_dir / "schedules.yml").write_text(
        yaml.safe_dump(
            {
                "models": {
                    "stg_customers": {"cron": "0 2 * * *", "daily_runs": 1},
                    "stg_orders": {"cron": "0 * * * *", "daily_runs": 24},
                    "stg_events": {"cron": "0 * * * *", "daily_runs": 24},
                    "stg_legacy_clicks": {"cron": "0 */6 * * *", "daily_runs": 4},
                    "dim_customers": {"cron": "0 3 * * *", "daily_runs": 1},
                    "fct_orders": {"cron": "0 * * * *", "daily_runs": 24},
                    "fct_events_daily": {"cron": "0 */4 * * *", "daily_runs": 6},
                    "mart_legacy_cohort_2024": {"cron": "0 */6 * * *", "daily_runs": 4},
                    "rpt_unused_attribution": {"cron": "0 4 * * *", "daily_runs": 1},
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    models: dict[str, str] = {
        "models/staging/stg_customers.sql": """{{ config(materialized='table', tags=['core', 'daily']) }}

SELECT
    customer_id,
    tenant_id,
    country,
    plan_tier,
    email,
    signup_date
FROM {{ source('raw', 'raw_customers') }}
""",
        "models/staging/stg_orders.sql": """{{ config(materialized='table', tags=['core', 'hourly']) }}

SELECT
    order_id,
    customer_id,
    tenant_id,
    order_date,
    status,
    amount_usd,
    country,
    sku_id,
    promo_code,
    order_notes
FROM {{ source('raw', 'raw_orders') }}
""",
        "models/staging/stg_events.sql": """{{ config(materialized='table', tags=['telemetry', 'hourly']) }}

SELECT
    event_id,
    customer_id,
    tenant_id,
    event_date,
    event_ts,
    event_type,
    country,
    session_id,
    user_agent
FROM {{ source('raw', 'raw_events') }}
""",
        "models/staging/stg_legacy_clicks.sql": """{{ config(materialized='table', tags=['marketing', 'legacy']) }}

SELECT
    click_id,
    customer_id,
    click_date,
    campaign_id,
    attribution_weight
FROM {{ source('raw', 'raw_legacy_clicks') }}
""",
        "models/marts/dim_customers.sql": """{{ config(materialized='table', cluster_by=['customer_id'], tags=['core']) }}

SELECT
    c.customer_id,
    c.tenant_id,
    c.country,
    c.plan_tier,
    c.signup_date,
    COUNT(o.order_id) AS lifetime_orders,
    COALESCE(SUM(o.amount_usd), 0) AS lifetime_spend_usd
FROM {{ ref('stg_customers') }} c
LEFT JOIN {{ ref('stg_orders') }} o
    ON c.customer_id = o.customer_id
GROUP BY 1, 2, 3, 4, 5
""",
        "models/marts/fct_orders.sql": """{{ config(materialized='table', tags=['core', 'revenue']) }}

SELECT
    o.order_id,
    o.customer_id,
    o.tenant_id,
    o.order_date,
    o.status,
    o.amount_usd,
    o.country,
    o.sku_id,
    o.promo_code,
    o.order_notes,
    c.plan_tier
FROM {{ ref('stg_orders') }} o
LEFT JOIN {{ ref('stg_customers') }} c
    ON o.customer_id = c.customer_id
""",
        "models/marts/fct_events_daily.sql": """{{ config(materialized='table', tags=['telemetry']) }}

SELECT
    e.event_date,
    e.tenant_id,
    e.country,
    e.event_type,
    e.customer_id,
    e.user_agent,
    COUNT(*) AS event_count
FROM {{ ref('stg_events') }} e
GROUP BY 1, 2, 3, 4, 5, 6
""",
        "models/marts/mart_legacy_cohort_2024.sql": """{{ config(materialized='table', tags=['legacy', 'deprecated_candidate']) }}

SELECT
    lc.campaign_id,
    lc.click_date,
    c.country,
    c.plan_tier,
    COUNT(*) AS total_clicks,
    SUM(lc.attribution_weight) AS weighted_touches
FROM {{ ref('stg_legacy_clicks') }} lc
LEFT JOIN {{ ref('stg_customers') }} c
    ON lc.customer_id = c.customer_id
GROUP BY 1, 2, 3, 4
""",
        "models/marts/rpt_unused_attribution.sql": """{{ config(materialized='table', tags=['marketing', 'executive_old']) }}

SELECT
    o.order_date,
    o.country,
    o.promo_code,
    COUNT(DISTINCT o.customer_id) AS unique_buyers,
    SUM(o.amount_usd) AS attributed_revenue
FROM {{ ref('stg_orders') }} o
WHERE o.status = 'completed'
GROUP BY 1, 2, 3
""",
    }

    for rel_path, content in models.items():
        (dbt_dir / rel_path).write_text(content, encoding="utf-8")


def _generate_30d_query_history(dbt_models: dict[str, Any], rng: random.Random) -> list[QueryEvent]:
    """Simulate a realistic 30-day multi-warehouse workload with scheduled builds, BI, and anti-patterns."""
    now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
    events: list[QueryEvent] = []
    qid = 1

    def add_event(
        *,
        sql: str,
        user: str,
        role: RoleType,
        ts: datetime,
        exec_ms: float,
        bytes_scanned: int,
        part_scanned: int | None = None,
        part_total: int | None = None,
        cost_usd: float | None = None,
        target_table: str | None = None,
        wh: str = "analytics_wh",
    ) -> None:
        nonlocal qid
        est_cost = cost_usd if cost_usd is not None else round((bytes_scanned / (1024**4)) * 5.0 + (exec_ms / 3_600_000.0) * 6.0, 4)
        events.append(
            QueryEvent(
                query_id=f"q_{qid:06d}",
                dialect="snowflake",
                sql=sql,
                user_name=user,
                role_type=role,
                warehouse_name=wh,
                timestamp=ts,
                execution_time_ms=round(exec_ms, 2),
                bytes_scanned=bytes_scanned,
                partitions_scanned=part_scanned,
                partitions_total=part_total,
                estimated_cost_usd=est_cost,
                target_table=target_table,
            )
        )
        qid += 1

    # 1. Producer scheduled builds over 30 days
    # We emit representative daily/6h/hourly runs for realistic cost attribution
    model_scan_bytes = {
        "staging.stg_customers": 180 * 1024**2,
        "staging.stg_orders": 32 * 1024**3,
        "staging.stg_events": 68 * 1024**3,
        "staging.stg_legacy_clicks": 28 * 1024**3,
        "analytics.dim_customers": 14 * 1024**3,
        "analytics.fct_orders": 48 * 1024**3,
        "analytics.fct_events_daily": 74 * 1024**3,
        "analytics.mart_legacy_cohort_2024": 54 * 1024**3,  # Zombie! Expensive 4x/day rebuild
        "analytics.rpt_unused_attribution": 42 * 1024**3,  # Zombie! Daily full scan rebuild
    }
    for day in range(30):
        day_base = now - timedelta(days=day)
        for canonical, spec in dbt_models.items():
            runs_today = max(int(spec.daily_runs), 1)
            # Sample hourly jobs as 4 aggregated/representative runs per day to keep file snappy while preserving accurate monthly cost
            sample_runs = min(runs_today, 6)
            weight_mult = runs_today / sample_runs
            for r in range(sample_runs):
                ts = day_base - timedelta(hours=(r * (24 // sample_runs)))
                b_scan = int(model_scan_bytes.get(canonical, 10 * 1024**3) * weight_mult * rng.uniform(0.95, 1.05))
                exec_ms = rng.uniform(12_000, 48_000) * weight_mult
                ctas = f"CREATE OR REPLACE TABLE {canonical} AS\n{spec.resolved_sql}"
                add_event(
                    sql=ctas,
                    user="dbt_prod_runner" if spec.layer != "staging" else "airflow_prod",
                    role=RoleType.PRODUCER,
                    ts=ts,
                    exec_ms=exec_ms,
                    bytes_scanned=b_scan,
                    part_scanned=400,
                    part_total=400,
                    target_table=canonical,
                    wh="transform_lg_wh",
                )

    # 2. BI Consumer Queries (Looker, Tableau, Superset) -> Read fct_orders, fct_events_daily, dim_customers
    # Notice: ZERO reads on mart_legacy_cohort_2024, rpt_unused_attribution, or stg_legacy_clicks!
    bi_queries = [
        (
            "looker_bi",
            "SELECT order_date, tenant_id, SUM(amount_usd) AS rev FROM analytics.fct_orders WHERE order_date >= '2026-11-01' AND tenant_id = 'tenant_12' GROUP BY 1, 2",
            64 * 1024**3,
            18_500,
            640,
            640,  # 100% partitions scanned due to missing partition/cluster keys!
        ),
        (
            "tableau_svc",
            "SELECT country, status, COUNT(*) AS orders, SUM(amount_usd) FROM analytics.fct_orders WHERE order_date BETWEEN '2026-11-10' AND '2026-11-30' AND country = 'US' GROUP BY 1, 2",
            58 * 1024**3,
            15_200,
            640,
            640,
        ),
        (
            "looker_bi",
            "SELECT tenant_id, plan_tier, lifetime_spend_usd FROM analytics.dim_customers WHERE customer_id IN (101, 205, 999)",
            4 * 1024**3,
            950,
            4,
            64,  # Already clustered on customer_id -> good pruning!
        ),
        (
            "superset_bi",
            "SELECT event_date, event_type, SUM(event_count) FROM analytics.fct_events_daily WHERE event_date >= '2026-11-20' AND tenant_id = 'tenant_4' GROUP BY 1, 2",
            85 * 1024**3,
            24_000,
            820,
            820,  # Partition pruning failure!
        ),
    ]
    for day in range(30):
        for q_idx, (user, sql, b_scan, exec_ms, p_scan, p_tot) in enumerate(bi_queries):
            for hit in range(3):
                ts = now - timedelta(days=day, hours=hit * 4 + q_idx)
                add_event(
                    sql=sql,
                    user=user,
                    role=RoleType.BI_CONSUMER,
                    ts=ts,
                    exec_ms=exec_ms * rng.uniform(0.9, 1.15),
                    bytes_scanned=int(b_scan * rng.uniform(0.95, 1.08)),
                    part_scanned=p_scan,
                    part_total=p_tot,
                    wh="bi_serving_wh",
                )

    # 3. Analyst Ad-Hoc Anti-Patterns (SELECT *, YEAR(date) non-SARGable, leading wildcard LIKE, CROSS JOIN, redundant ORDER BY)
    analyst_antipatterns = [
        (
            "analyst_maya",
            "SELECT * FROM analytics.fct_orders WHERE YEAR(order_date) = 2026 AND tenant_id = 'tenant_7'",
            92 * 1024**3,
            29_400,
            640,
            640,
        ),
        (
            "analyst_rohan",
            "SELECT * FROM analytics.fct_events_daily WHERE CAST(event_date AS VARCHAR) LIKE '2026-11%' AND country = 'DE'",
            110 * 1024**3,
            34_100,
            820,
            820,
        ),
        (
            "analyst_maya",
            "WITH sorted_orders AS (SELECT order_id, tenant_id, amount_usd FROM analytics.fct_orders ORDER BY amount_usd DESC) SELECT tenant_id, SUM(amount_usd) FROM sorted_orders WHERE tenant_id = 'tenant_19' GROUP BY 1",
            72 * 1024**3,
            21_000,
            640,
            640,
        ),
        (
            "analyst_dev",
            "SELECT o.order_id, c.email FROM staging.stg_orders o CROSS JOIN staging.stg_customers c WHERE c.email LIKE '%@gmail.com%' LIMIT 100",
            145 * 1024**3,
            51_200,
            400,
            400,
        ),
        (
            "ds_feature_job",
            "SELECT event_date, tenant_id, event_type, event_count FROM analytics.fct_events_daily",
            120 * 1024**3,
            31_000,
            820,
            820,
        ),
    ]
    for day in range(0, 30, 2):
        for idx, (user, sql, b_scan, exec_ms, p_scan, p_tot) in enumerate(analyst_antipatterns):
            ts = now - timedelta(days=day, hours=idx + 1)
            add_event(
                sql=sql,
                user=user,
                role=RoleType.ANALYST,
                ts=ts,
                exec_ms=exec_ms * rng.uniform(0.9, 1.15),
                bytes_scanned=int(b_scan * rng.uniform(0.95, 1.05)),
                part_scanned=p_scan,
                part_total=p_tot,
                wh="adhoc_xl_wh",
            )

    return events


def _write_snowflake_csv(path: Path, events: list[QueryEvent]) -> None:
    fieldnames = [
        "QUERY_ID",
        "QUERY_TEXT",
        "USER_NAME",
        "ROLE_NAME",
        "WAREHOUSE_NAME",
        "START_TIME",
        "TOTAL_ELAPSED_TIME",
        "BYTES_SCANNED",
        "PARTITIONS_SCANNED",
        "PARTITIONS_TOTAL",
        "CREDITS_USED_CLOUD_SERVICES",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for ev in events:
            writer.writerow(
                {
                    "QUERY_ID": ev.query_id,
                    "QUERY_TEXT": ev.sql.replace("\n", " "),
                    "USER_NAME": ev.user_name,
                    "ROLE_NAME": ev.role_type.value.upper(),
                    "WAREHOUSE_NAME": ev.warehouse_name,
                    "START_TIME": ev.timestamp.isoformat(),
                    "TOTAL_ELAPSED_TIME": ev.execution_time_ms,
                    "BYTES_SCANNED": ev.bytes_scanned,
                    "PARTITIONS_SCANNED": ev.partitions_scanned if ev.partitions_scanned is not None else "",
                    "PARTITIONS_TOTAL": ev.partitions_total if ev.partitions_total is not None else "",
                    "CREDITS_USED_CLOUD_SERVICES": round(ev.estimated_cost_usd / 3.0, 5),
                }
            )
