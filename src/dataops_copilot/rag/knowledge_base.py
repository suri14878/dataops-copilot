from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import chromadb
from chromadb.config import Settings
from sentence_transformers import SentenceTransformer

from dataops_copilot.config import CONTRACTS, RAG_DIR, RUNBOOKS
from dataops_copilot.pipelines.metrics import get_latest_health, get_recent_quality_checks, metrics_as_text

COLLECTION_NAME = "dataops_copilot_docs"
MODEL_NAME = "all-MiniLM-L6-v2"


@lru_cache(maxsize=1)
def get_client():
    return chromadb.PersistentClient(path=str(RAG_DIR), settings=Settings(anonymized_telemetry=False))


@lru_cache(maxsize=1)
def get_collection():
    return get_client().get_or_create_collection(COLLECTION_NAME)


@lru_cache(maxsize=1)
def get_embedder():
    return SentenceTransformer(MODEL_NAME)


def _read_text_files(paths: list[Path]) -> list[dict[str, str]]:
    docs = []
    for path in paths:
        try:
            docs.append(
                {
                    "id": str(path).replace("\\", "/"),
                    "text": path.read_text(encoding="utf-8", errors="ignore"),
                    "source": str(path),
                }
            )
        except OSError:
            continue
    return docs


def collect_docs() -> list[dict[str, str]]:
    docs = _read_text_files(list(CONTRACTS.glob("*.yaml")) + list(RUNBOOKS.glob("*.md")))

    latest_health = get_latest_health(limit=100)
    if not latest_health.empty:
        docs.append(
            {
                "id": "duckdb:run_metrics",
                "text": latest_health.to_csv(index=False),
                "source": "duckdb:run_metrics",
            }
        )

    recent_quality = get_recent_quality_checks(limit=100)
    if not recent_quality.empty:
        docs.append(
            {
                "id": "duckdb:quality_checks",
                "text": recent_quality.to_csv(index=False),
                "source": "duckdb:quality_checks",
            }
        )

    docs.append(
        {
            "id": "health_summary",
            "text": metrics_as_text(),
            "source": "duckdb:pipeline_health_summary",
        }
    )
    return docs


def rebuild_collection() -> dict[str, object]:
    RAG_DIR.mkdir(parents=True, exist_ok=True)
    collection = get_collection()
    try:
        existing = collection.get()
        ids = existing.get("ids", [])
        if ids:
            collection.delete(ids=ids)
    except Exception:
        pass

    docs = collect_docs()
    embedder = get_embedder()
    embeddings = embedder.encode([doc["text"] for doc in docs], show_progress_bar=False).tolist()
    collection.add(
        ids=[doc["id"] for doc in docs],
        documents=[doc["text"] for doc in docs],
        metadatas=[{"source": doc["source"]} for doc in docs],
        embeddings=embeddings,
    )
    return {"indexed_docs": len(docs), "rag_dir": str(RAG_DIR)}


def _source_priority(query: str, source: str) -> int:
    query_lower = query.lower()
    source_lower = source.lower()
    score = 0

    if any(token in query_lower for token in ["latest", "status", "run", "health", "materialized"]):
        if "pipeline_health_summary" in source_lower:
            score += 6
        if "run_metrics" in source_lower:
            score += 5
        if "quality_checks" in source_lower:
            score += 2

    if any(token in query_lower for token in ["quality", "contract", "null", "duplicate", "freshness", "failed", "failure"]):
        if "quality_checks" in source_lower:
            score += 6
        if "contracts" in source_lower:
            score += 5
        if "runbook" in source_lower:
            score += 2

    if any(token in query_lower for token in ["stream", "event"]):
        if "stream" in source_lower:
            score += 4

    if any(token in query_lower for token in ["order", "kpi", "revenue"]):
        if "orders" in source_lower:
            score += 4

    return score


def retrieve_context(query: str, k: int = 4) -> list[tuple[str, dict[str, str]]]:
    collection = get_collection()
    embedder = get_embedder()
    query_embedding = embedder.encode([query]).tolist()[0]
    result = collection.query(query_embeddings=[query_embedding], n_results=max(k * 2, 8))
    docs = result.get("documents", [[]])[0]
    metas = result.get("metadatas", [[]])[0]
    pairs = list(zip(docs, metas))
    ranked = sorted(
        pairs,
        key=lambda pair: _source_priority(query, (pair[1] or {}).get("source", "")),
        reverse=True,
    )
    return ranked[:k]
