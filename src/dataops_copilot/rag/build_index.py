from __future__ import annotations

from dataops_copilot.rag.knowledge_base import rebuild_collection


def build_index() -> dict[str, object]:
    return rebuild_collection()


if __name__ == "__main__":
    print(build_index())
