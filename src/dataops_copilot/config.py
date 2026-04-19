from __future__ import annotations

from pathlib import Path

BASE = Path(__file__).resolve().parents[2]

DATA = BASE / "data"
LANDING = DATA / "landing"
LANDING_BATCH = LANDING / "batch"
LANDING_STREAM = LANDING / "stream"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
LOGS = DATA / "logs"
METRICS = DATA / "metrics"
CONTRACTS = DATA / "contracts"
RUNBOOKS = DATA / "runbooks"
RAG_DIR = DATA / "rag_store"

DUCKDB_DIR = BASE / "duckdb"
DUCKDB_PATH = DUCKDB_DIR / "warehouse.duckdb"

for path in [
    LANDING,
    LANDING_BATCH,
    LANDING_STREAM,
    BRONZE,
    SILVER,
    GOLD,
    LOGS,
    METRICS,
    CONTRACTS,
    RUNBOOKS,
    RAG_DIR,
    DUCKDB_DIR,
]:
    path.mkdir(parents=True, exist_ok=True)
