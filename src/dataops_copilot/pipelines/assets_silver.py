from __future__ import annotations

import time
import uuid

import pandas as pd
from dagster import asset

from dataops_copilot.config import SILVER
from dataops_copilot.pipelines.metrics import record_metric, record_quality_checks
from dataops_copilot.pipelines.quality import validate_df
from dataops_copilot.resources.duckdb_resource import get_conn


def _run_id(context) -> str:
    return getattr(context, "run_id", f"manual-{uuid.uuid4().hex[:12]}")


@asset(deps=["bronze_orders_batch"])
def silver_orders(context, bronze_orders_batch: str) -> str:
    started = time.time()
    run_id = _run_id(context)

    if bronze_orders_batch == "no-op":
        record_metric(run_id=run_id, asset_name="silver_orders", status="no-op", details="Skipped because Bronze batch had no new files.")
        return "no-op"

    query = """
        SELECT
            CAST(order_id AS BIGINT) AS order_id,
            CAST(user_id AS BIGINT) AS user_id,
            CAST(order_ts AS TIMESTAMP) AS order_ts,
            ROUND(CAST(amount AS DOUBLE), 2) AS amount,
            UPPER(TRIM(CAST(status AS VARCHAR))) AS status,
            CAST(__source_file AS VARCHAR) AS source_file,
            CAST(__ingestion_ts AS TIMESTAMP) AS ingestion_ts,
            CAST(__batch_id AS VARCHAR) AS batch_id
        FROM read_parquet(?)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(order_id AS BIGINT) ORDER BY CAST(__ingestion_ts AS TIMESTAMP) DESC) = 1
    """
    con = get_conn()
    df = con.execute(query, [bronze_orders_batch]).df()
    con.close()

    q = validate_df("orders", df)
    for name, ok, details in q.checks:
        context.log.info(f"[QUALITY] {name} ok={ok} | {details}")
    record_quality_checks(run_id, "orders", q.checks)

    if not q.passed:
        record_metric(
            run_id=run_id,
            asset_name="silver_orders",
            status="failed",
            rows=len(df),
            duration_ms=int((time.time() - started) * 1000),
            freshness_hours=q.freshness_hours,
            null_rate=q.null_rate,
            details="Quality gate failed for orders.",
        )
        raise Exception("Quality gate failed for dataset=orders. Inspect quality_checks and Dagster logs.")

    out_path = SILVER / f"orders_silver_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    df.to_parquet(out_path, index=False)

    record_metric(
        run_id=run_id,
        asset_name="silver_orders",
        status="success",
        rows=len(df),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        freshness_hours=q.freshness_hours,
        null_rate=q.null_rate,
        details="Orders Silver layer built successfully.",
    )
    context.log.info(f"Wrote Silver orders parquet: {out_path}")
    return str(out_path)


@asset(deps=["bronze_stream_events"])
def silver_stream_events(context, bronze_stream_events: str) -> str:
    started = time.time()
    run_id = _run_id(context)

    if bronze_stream_events == "no-op":
        record_metric(run_id=run_id, asset_name="silver_stream_events", status="no-op", details="Skipped because Bronze stream had no new files.")
        return "no-op"

    query = """
        SELECT
            CAST(event_id AS VARCHAR) AS event_id,
            CAST(order_id AS BIGINT) AS order_id,
            CAST(event_ts AS TIMESTAMP) AS event_ts,
            UPPER(TRIM(CAST(event_type AS VARCHAR))) AS event_type,
            UPPER(TRIM(CAST(status AS VARCHAR))) AS status,
            CAST(window_start AS TIMESTAMP) AS window_start,
            CAST(window_end AS TIMESTAMP) AS window_end,
            CAST(__source_file AS VARCHAR) AS source_file,
            CAST(__ingestion_ts AS TIMESTAMP) AS ingestion_ts,
            CAST(__batch_id AS VARCHAR) AS batch_id
        FROM read_parquet(?)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(event_id AS VARCHAR) ORDER BY CAST(__ingestion_ts AS TIMESTAMP) DESC) = 1
    """
    con = get_conn()
    df = con.execute(query, [bronze_stream_events]).df()
    con.close()

    q = validate_df("stream_events", df)
    for name, ok, details in q.checks:
        context.log.info(f"[QUALITY] {name} ok={ok} | {details}")
    record_quality_checks(run_id, "stream_events", q.checks)

    if not q.passed:
        record_metric(
            run_id=run_id,
            asset_name="silver_stream_events",
            status="failed",
            rows=len(df),
            duration_ms=int((time.time() - started) * 1000),
            freshness_hours=q.freshness_hours,
            null_rate=q.null_rate,
            details="Quality gate failed for stream events.",
        )
        raise Exception("Quality gate failed for dataset=stream_events. Inspect quality_checks and Dagster logs.")

    out_path = SILVER / f"stream_events_silver_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    df.to_parquet(out_path, index=False)

    record_metric(
        run_id=run_id,
        asset_name="silver_stream_events",
        status="success",
        rows=len(df),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        freshness_hours=q.freshness_hours,
        null_rate=q.null_rate,
        details="Streaming Silver layer built successfully.",
    )
    context.log.info(f"Wrote Silver stream parquet: {out_path}")
    return str(out_path)
