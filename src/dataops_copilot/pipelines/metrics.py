from __future__ import annotations

import json
from typing import Iterable

import pandas as pd

from dataops_copilot.resources.duckdb_resource import get_conn


def ensure_metrics_tables() -> None:
    con = get_conn()
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS run_metrics (
            ts TIMESTAMP,
            run_id VARCHAR,
            asset_name VARCHAR,
            status VARCHAR,
            rows BIGINT,
            output_path VARCHAR,
            duration_ms BIGINT,
            freshness_hours DOUBLE,
            null_rate DOUBLE,
            details VARCHAR
        );
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS quality_checks (
            ts TIMESTAMP,
            run_id VARCHAR,
            dataset VARCHAR,
            check_name VARCHAR,
            passed BOOLEAN,
            details VARCHAR
        );
        """
    )
    con.close()


def record_metric(
    *,
    run_id: str,
    asset_name: str,
    status: str,
    rows: int = 0,
    output_path: str = "",
    duration_ms: int = 0,
    freshness_hours: float | None = None,
    null_rate: float | None = None,
    details: str = "",
) -> None:
    ensure_metrics_tables()
    con = get_conn()
    con.execute(
        """
        INSERT INTO run_metrics
        SELECT
            now(),
            ?,
            ?,
            ?,
            ?,
            ?,
            ?,
            ?,
            ?,
            ?
        """,
        [
            run_id,
            asset_name,
            status,
            rows,
            output_path,
            duration_ms,
            freshness_hours,
            null_rate,
            details,
        ],
    )
    con.close()


def record_quality_checks(run_id: str, dataset: str, checks: Iterable[tuple[str, bool, str]]) -> None:
    ensure_metrics_tables()
    rows = [(run_id, dataset, name, passed, details) for name, passed, details in checks]
    if not rows:
        return
    con = get_conn()
    con.executemany(
        """
        INSERT INTO quality_checks
        SELECT now(), ?, ?, ?, ?, ?
        """,
        rows,
    )
    con.close()


def get_latest_health(limit: int = 50) -> pd.DataFrame:
    ensure_metrics_tables()
    con = get_conn()
    df = con.execute(
        """
        SELECT
            ts,
            run_id,
            asset_name,
            status,
            rows,
            duration_ms,
            freshness_hours,
            null_rate,
            output_path,
            details
        FROM run_metrics
        ORDER BY ts DESC
        LIMIT ?
        """,
        [limit],
    ).df()
    con.close()
    return df


def get_recent_quality_checks(limit: int = 100) -> pd.DataFrame:
    ensure_metrics_tables()
    con = get_conn()
    df = con.execute(
        """
        SELECT ts, run_id, dataset, check_name, passed, details
        FROM quality_checks
        ORDER BY ts DESC
        LIMIT ?
        """,
        [limit],
    ).df()
    con.close()
    return df


def get_pipeline_health_summary() -> dict[str, object]:
    metrics = get_latest_health(limit=200)
    quality = get_recent_quality_checks(limit=200)

    latest_by_asset = []
    if not metrics.empty:
        latest_by_asset = (
            metrics.sort_values("ts", ascending=False)
            .groupby("asset_name", as_index=False)
            .first()[["asset_name", "status", "rows", "duration_ms", "freshness_hours"]]
            .to_dict(orient="records")
        )

    failures = []
    if not metrics.empty:
        failures = metrics.loc[metrics["status"].isin(["failed", "warning"])].head(10).to_dict(orient="records")

    summary = {
        "asset_statuses": latest_by_asset,
        "recent_failures": failures,
        "quality_failures": quality.loc[quality["passed"] == False].head(20).to_dict(orient="records"),  # noqa: E712
    }
    return summary


def metrics_as_text() -> str:
    summary = get_pipeline_health_summary()
    return json.dumps(summary, indent=2, default=str)
