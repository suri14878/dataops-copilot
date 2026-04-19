from __future__ import annotations

import time
import uuid

import pandas as pd
from dagster import asset

from dataops_copilot.config import GOLD
from dataops_copilot.pipelines.metrics import record_metric
from dataops_copilot.resources.duckdb_resource import get_conn


def _run_id(context) -> str:
    return getattr(context, "run_id", f"manual-{uuid.uuid4().hex[:12]}")


@asset(deps=["silver_orders"])
def gold_daily_kpis(context, silver_orders: str) -> str:
    started = time.time()
    run_id = _run_id(context)

    if silver_orders == "no-op":
        record_metric(run_id=run_id, asset_name="gold_daily_kpis", status="no-op", details="Skipped because Silver orders had no new output.")
        return "no-op"

    query = """
        SELECT
            DATE(order_ts) AS day,
            COUNT(*) AS orders,
            ROUND(SUM(amount), 2) AS total_amount,
            ROUND(AVG(amount), 2) AS avg_amount,
            SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_orders,
            ROUND(100.0 * SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS cancelled_pct
        FROM read_parquet(?)
        GROUP BY 1
        ORDER BY 1
    """
    con = get_conn()
    kpi = con.execute(query, [silver_orders]).df()
    con.close()
    out_path = GOLD / f"daily_kpis_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    kpi.to_parquet(out_path, index=False)

    record_metric(
        run_id=run_id,
        asset_name="gold_daily_kpis",
        status="success",
        rows=len(kpi),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        details="Daily KPI output generated.",
    )
    context.log.info(f"Wrote Gold KPI parquet: {out_path}")
    return str(out_path)


@asset(deps=["silver_orders", "silver_stream_events"])
def gold_operational_summary(
    context, silver_orders: str, silver_stream_events: str
) -> str:
    started = time.time()
    run_id = _run_id(context)

    if silver_orders == "no-op" and silver_stream_events == "no-op":
        record_metric(run_id=run_id, asset_name="gold_operational_summary", status="no-op", details="No new Silver outputs available.")
        return "no-op"

    orders_path = silver_orders if silver_orders != "no-op" else None
    events_path = silver_stream_events if silver_stream_events != "no-op" else None

    if not orders_path:
        con = get_conn()
        summary = con.execute(
            """
            SELECT
                DATE(event_ts) AS day,
                COUNT(*) AS event_count,
                COUNT(DISTINCT order_id) AS distinct_orders,
                SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_events
            FROM read_parquet(?)
            GROUP BY 1
            ORDER BY 1
            """,
            [events_path],
        ).df()
        con.close()
    elif not events_path:
        con = get_conn()
        summary = con.execute(
            """
            SELECT
                DATE(order_ts) AS day,
                COUNT(*) AS event_count,
                COUNT(DISTINCT order_id) AS distinct_orders,
                SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_events
            FROM read_parquet(?)
            GROUP BY 1
            ORDER BY 1
            """,
            [orders_path],
        ).df()
        con.close()
    else:
        con = get_conn()
        summary = con.execute(
            """
            WITH orders_daily AS (
                SELECT
                    DATE(order_ts) AS day,
                    COUNT(*) AS order_count,
                    SUM(amount) AS revenue
                FROM read_parquet(?)
                GROUP BY 1
            ),
            stream_daily AS (
                SELECT
                    DATE(event_ts) AS day,
                    COUNT(*) AS event_count,
                    SUM(CASE WHEN event_type = 'ORDER_CANCELLED' THEN 1 ELSE 0 END) AS cancelled_events
                FROM read_parquet(?)
                GROUP BY 1
            )
            SELECT
                COALESCE(o.day, s.day) AS day,
                COALESCE(o.order_count, 0) AS order_count,
                ROUND(COALESCE(o.revenue, 0), 2) AS revenue,
                COALESCE(s.event_count, 0) AS event_count,
                COALESCE(s.cancelled_events, 0) AS cancelled_events,
                CASE
                    WHEN COALESCE(s.cancelled_events, 0) > 5 THEN TRUE
                    ELSE FALSE
                END AS anomaly_flag
            FROM orders_daily o
            FULL OUTER JOIN stream_daily s ON o.day = s.day
            ORDER BY 1
            """,
            [orders_path, events_path],
        ).df()
        con.close()

    out_path = GOLD / f"operational_summary_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    summary.to_parquet(out_path, index=False)

    record_metric(
        run_id=run_id,
        asset_name="gold_operational_summary",
        status="success",
        rows=len(summary),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        details="Operational summary and anomaly flags generated.",
    )
    context.log.info(f"Wrote Gold operational summary parquet: {out_path}")
    return str(out_path)
