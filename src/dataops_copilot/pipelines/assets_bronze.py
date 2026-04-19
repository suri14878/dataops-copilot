from __future__ import annotations

import json
import time
import uuid
from pathlib import Path

import pandas as pd
from dagster import asset

from dataops_copilot.config import BRONZE, LANDING_BATCH, LANDING_STREAM, LOGS
from dataops_copilot.pipelines.metrics import record_metric

PROCESSED_FILE = LOGS / "processed_files.json"


def _load_processed() -> dict[str, list[str]]:
    if PROCESSED_FILE.exists():
        return json.loads(PROCESSED_FILE.read_text(encoding="utf-8"))
    return {"batch": [], "stream": []}


def _save_processed(processed: dict[str, list[str]]) -> None:
    PROCESSED_FILE.write_text(json.dumps(processed, indent=2), encoding="utf-8")


def _run_id(context) -> str:
    return getattr(context, "run_id", f"manual-{uuid.uuid4().hex[:12]}")


def _append_metadata(df: pd.DataFrame, source_file: str) -> pd.DataFrame:
    out = df.copy()
    out["__source_file"] = source_file
    out["__ingestion_ts"] = pd.Timestamp.utcnow().isoformat()
    out["__batch_id"] = uuid.uuid4().hex[:12]
    return out


@asset
def bronze_orders_batch(context) -> str:
    started = time.time()
    processed = _load_processed()
    existing = set(processed.get("batch", []))
    files = sorted(LANDING_BATCH.glob("orders_*.csv"))
    new_files = [path for path in files if path.name not in existing]
    run_id = _run_id(context)

    if not new_files:
        context.log.info("No new batch landing files found.")
        record_metric(run_id=run_id, asset_name="bronze_orders_batch", status="no-op", details="No new CSV files found.")
        return "no-op"

    frames = []
    for path in new_files:
        frame = pd.read_csv(path)
        frames.append(_append_metadata(frame, path.name))
        existing.add(path.name)

    out = pd.concat(frames, ignore_index=True)
    out_path = BRONZE / f"orders_bronze_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    out.to_parquet(out_path, index=False)

    processed["batch"] = sorted(existing)
    _save_processed(processed)

    record_metric(
        run_id=run_id,
        asset_name="bronze_orders_batch",
        status="success",
        rows=len(out),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        details=f"Ingested {len(new_files)} batch files.",
    )
    context.log.info(f"Wrote Bronze batch parquet: {out_path}")
    return str(out_path)


@asset
def bronze_stream_events(context) -> str:
    started = time.time()
    processed = _load_processed()
    existing = set(processed.get("stream", []))
    files = sorted(LANDING_STREAM.glob("events_*.jsonl"))
    new_files = [path for path in files if path.name not in existing]
    run_id = _run_id(context)

    if not new_files:
        context.log.info("No new stream event files found.")
        record_metric(run_id=run_id, asset_name="bronze_stream_events", status="no-op", details="No new event windows found.")
        return "no-op"

    frames = []
    for path in new_files:
        frame = pd.read_json(path, lines=True)
        frames.append(_append_metadata(frame, path.name))
        existing.add(path.name)

    out = pd.concat(frames, ignore_index=True)
    out_path = BRONZE / f"stream_events_bronze_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    out.to_parquet(out_path, index=False)

    processed["stream"] = sorted(existing)
    _save_processed(processed)

    record_metric(
        run_id=run_id,
        asset_name="bronze_stream_events",
        status="success",
        rows=len(out),
        output_path=str(out_path),
        duration_ms=int((time.time() - started) * 1000),
        details=f"Ingested {len(new_files)} streaming windows.",
    )
    context.log.info(f"Wrote Bronze stream parquet: {out_path}")
    return str(out_path)
