from __future__ import annotations

import os
from textwrap import shorten

from openai import OpenAI

from dataops_copilot.pipelines.metrics import get_latest_health, get_recent_quality_checks
from dataops_copilot.rag.knowledge_base import retrieve_context


def _fallback_triage(question: str, retrieved: list[tuple[str, dict[str, str]]]) -> str:
    latest = get_latest_health(limit=20)
    quality = get_recent_quality_checks(limit=20)

    summary = "No recent failures detected."
    probable_root_cause = "Insufficient evidence."
    impacted_assets = "Unknown"
    remediation = "Review recent logs, data contracts, and upstream source files."

    if not latest.empty:
        recent_failures = latest.loc[latest["status"].isin(["failed", "warning"])]
        if not recent_failures.empty:
            first = recent_failures.iloc[0]
            summary = f"Latest notable incident is {first['asset_name']} with status={first['status']}."
            impacted_assets = str(first["asset_name"])
            probable_root_cause = str(first["details"])

    if not quality.empty:
        failed_quality = quality.loc[quality["passed"] == False]  # noqa: E712
        if not failed_quality.empty:
            first_q = failed_quality.iloc[0]
            probable_root_cause = f"{first_q['check_name']} failed for dataset={first_q['dataset']}: {first_q['details']}"
            remediation = "Inspect the latest landing file, compare against the dataset contract, correct input or update the contract if the business rule changed."

    evidence_lines = []
    for idx, (doc, meta) in enumerate(retrieved, start=1):
        source = (meta or {}).get("source", "unknown")
        evidence_lines.append(f"{idx}. {source} -> {shorten(doc.replace(chr(10), ' '), width=220, placeholder='...')}")

    return "\n".join(
        [
            "## Incident Summary",
            summary,
            "",
            "## Probable Root Cause",
            probable_root_cause,
            "",
            "## Impacted Assets",
            impacted_assets,
            "",
            "## Recommended Remediation",
            remediation,
            "",
            "## Evidence",
            "\n".join(evidence_lines) if evidence_lines else "No retrieved evidence.",
            "",
            "## User Question",
            question,
        ]
    )


def generate_incident_report(question: str, k: int = 5) -> str:
    retrieved = retrieve_context(question, k=k)
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not api_key:
        return _fallback_triage(question, retrieved)

    blocks = []
    for idx, (doc, meta) in enumerate(retrieved, start=1):
        source = (meta or {}).get("source", "unknown")
        blocks.append(f"Source {idx}: {source}\n{doc[:1600]}")

    prompt = f"""
You are a bounded DataOps incident triage assistant.
Use only the provided evidence. If evidence is weak, say so explicitly.

User question:
{question}

Evidence:
{'\n\n'.join(blocks)}

Return a concise report with these sections:
1. Incident Summary
2. Probable Root Cause
3. Impacted Assets
4. Recommended Remediation
5. Evidence
""".strip()

    client = OpenAI(api_key=api_key)
    response = client.chat.completions.create(
        model="gpt-4o-mini",
        temperature=0.2,
        messages=[{"role": "user", "content": prompt}],
    )
    return response.choices[0].message.content or _fallback_triage(question, retrieved)
