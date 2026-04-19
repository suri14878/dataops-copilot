from __future__ import annotations

import os
from textwrap import shorten

import streamlit as st
from openai import OpenAI

from dataops_copilot.pipelines.metrics import get_latest_health, get_pipeline_health_summary, get_recent_quality_checks
from dataops_copilot.rag.build_index import build_index
from dataops_copilot.rag.knowledge_base import retrieve_context
from dataops_copilot.rag.triage import generate_incident_report


def _format_evidence(retrieved: list[tuple[str, dict[str, str]]]) -> str:
    lines = []
    for idx, (doc, meta) in enumerate(retrieved, start=1):
        source = (meta or {}).get("source", "unknown")
        preview = shorten(" ".join(doc.split()), width=180, placeholder="...")
        lines.append(f"{idx}. {source} -> {preview}")
    return "\n".join(lines) if lines else "No evidence retrieved."


def _answer_without_openai(query: str, retrieved: list[tuple[str, dict[str, str]]]) -> str:
    query_lower = query.lower()
    latest_health = get_latest_health(limit=30)
    summary = get_pipeline_health_summary()
    recent_quality = get_recent_quality_checks(limit=30)

    if any(token in query_lower for token in ["latest", "status", "run", "health", "materialized"]):
        if latest_health.empty:
            answer = "No run metrics are available yet."
        else:
            latest_ts = latest_health.iloc[0]["ts"]
            statuses = summary.get("asset_statuses", [])
            formatted = ", ".join(f"{row['asset_name']}={row['status']}" for row in statuses[:6])
            answer = f"Latest recorded pipeline activity is from {latest_ts}. Current asset statuses: {formatted}."
        return "\n".join(
            [
                "## Local Summary",
                answer,
                "",
                "## Evidence",
                _format_evidence(retrieved),
            ]
        )

    if any(token in query_lower for token in ["quality", "contract", "null", "duplicate", "freshness", "failed", "failure"]):
        failed_quality = recent_quality.loc[recent_quality["passed"] == False]  # noqa: E712
        recent_failures = summary.get("recent_failures", [])
        if not failed_quality.empty:
            row = failed_quality.iloc[0]
            answer = f"Most recent quality issue: dataset={row['dataset']}, check={row['check_name']}, details={row['details']}."
        elif recent_failures:
            row = recent_failures[0]
            answer = f"Most recent pipeline warning/failure: asset={row['asset_name']}, status={row['status']}, details={row['details']}."
        else:
            answer = "No recent failures or quality-check violations are recorded."
        return "\n".join(
            [
                "## Local Summary",
                answer,
                "",
                "## Evidence",
                _format_evidence(retrieved),
            ]
        )

    if not latest_health.empty:
        latest_ts = latest_health.iloc[0]["ts"]
        latest_asset = latest_health.iloc[0]["asset_name"]
        answer = f"The latest tracked asset event is {latest_asset} at {latest_ts}. Ask about status, failures, or quality checks for a more focused summary."
    else:
        answer = "The pipeline health tables are currently empty."

    return "\n".join(
        [
            "## Local Summary",
            answer,
            "",
            "## Evidence",
            _format_evidence(retrieved),
        ]
    )


def synthesize_answer(query: str, retrieved: list[tuple[str, dict[str, str]]]) -> str:
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    evidence = []
    for idx, (doc, meta) in enumerate(retrieved, start=1):
        source = (meta or {}).get("source", "unknown")
        evidence.append(f"Source {idx}: {source}\n{doc[:1200]}")
    evidence_text = "\n\n".join(evidence)

    if not api_key:
        return _answer_without_openai(query, retrieved)

    prompt = f"""
You are a DataOps Copilot answering operational questions about a mini lakehouse.
Use only the evidence below and clearly state if something is missing.

User question:
{query}

Evidence:
{evidence_text}

Return:
1. Answer
2. Evidence used
3. Next steps
""".strip()

    client = OpenAI(api_key=api_key)
    response = client.chat.completions.create(
        model="gpt-4o-mini",
        temperature=0.2,
        messages=[{"role": "user", "content": prompt}],
    )
    return response.choices[0].message.content or evidence_text


st.set_page_config(page_title="DataOps Copilot", layout="wide")
st.title("DataOps Copilot")
st.caption("Observability-first mini lakehouse with RAG-based incident triage")

with st.sidebar:
    st.header("Controls")
    if st.button("Rebuild RAG Index"):
        result = build_index()
        st.success(f"Indexed {result['indexed_docs']} documents")
    st.markdown("---")
    st.caption("Optional OpenAI key for answer synthesis")
    st.code('setx OPENAI_API_KEY "your_key_here"')

health_col, quality_col = st.columns(2)

with health_col:
    st.subheader("Latest Pipeline Health")
    st.dataframe(get_latest_health(limit=30), width="stretch")
    st.subheader("Health Summary")
    st.json(get_pipeline_health_summary())

with quality_col:
    st.subheader("Recent Quality Checks")
    st.dataframe(get_recent_quality_checks(limit=30), width="stretch")

st.markdown("---")
chat_col, triage_col = st.columns(2)

with chat_col:
    st.subheader("Copilot Q&A")
    if "messages" not in st.session_state:
        st.session_state.messages = []

    for message in st.session_state.messages:
        with st.chat_message(message["role"]):
            st.markdown(message["content"])

    user_question = st.chat_input("Ask about failures, data quality, lineage hints, or last run status.")
    if user_question:
        st.session_state.messages.append({"role": "user", "content": user_question})
        with st.chat_message("user"):
            st.markdown(user_question)

        retrieved = retrieve_context(user_question, k=4)
        answer = synthesize_answer(user_question, retrieved)

        st.session_state.messages.append({"role": "assistant", "content": answer})
        with st.chat_message("assistant"):
            st.markdown(answer)

with triage_col:
    st.subheader("Incident Triage")
    default_prompt = "Why did the latest Silver pipeline run fail, what was impacted, and what should I do next?"
    triage_question = st.text_area("Incident prompt", value=default_prompt, height=120)
    if st.button("Generate Incident Report"):
        report = generate_incident_report(triage_question)
        st.markdown(report)
