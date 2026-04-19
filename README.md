# DataOps Copilot

DataOps Copilot is a laptop-friendly mini lakehouse project that implements batch ingestion, simulated streaming ingestion, Bronze/Silver/Gold modeling, contracts-based quality gates, observability metrics, and a local RAG assistant for incident triage.

## Project scope

- Batch + simulated streaming ingestion
- Bronze/Silver/Gold Parquet datasets
- Dagster orchestration
- DuckDB-backed metrics and health summaries
- YAML data contracts and automated validation
- Local RAG over runbooks, contracts, schemas, and operational metrics
- Bounded incident triage workflow
- Streamlit mini UI for monitoring and Q&A

## Quick start

1. Create and activate a virtual environment.
2. Install dependencies with `pip install -r requirements.txt`.
3. Install the package in editable mode with `pip install -e .`.
4. Generate sample landing data:
   - `python -m dataops_copilot.tools.generate_batch_data`
   - `python -m dataops_copilot.tools.generate_stream_events`
5. Start Dagster with `dagster dev -m dataops_copilot`.
6. Build the RAG index with `python -m dataops_copilot.rag.build_index`.
7. Start the UI with `streamlit run streamlit_app.py`.

## Demo flow

1. Run the Bronze, Silver, and Gold assets successfully.
2. Edit `data/contracts/orders.yaml` to remove one allowed status value.
3. Generate another batch of orders.
4. Re-run the batch Bronze and Silver assets to trigger a contract failure.
5. Rebuild the RAG index and ask the Copilot what failed and what to do next.
