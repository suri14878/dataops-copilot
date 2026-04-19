# Streaming Events Runbook

## Pipeline overview

- `generate_stream_events.py` simulates streaming order lifecycle events as newline-delimited JSON files.
- `bronze_stream_events` ingests each dropped event file and stamps it with metadata.
- `silver_stream_events` standardizes event timestamps and validates the stream dataset contract.
- `gold_operational_summary` combines Silver orders and streaming windows to support trend monitoring and incident context.

## Common failures

### Freshness warning or no-op on the stream

Possible causes:

- No new event files were generated.
- Event timestamps are too old relative to the freshness threshold.

Remediation:

1. Generate another stream file.
2. Confirm event timestamps in the latest file are recent.
3. Check `run_metrics` for a `no-op` or `warning` status.

### Schema drift in event records

Possible causes:

- Missing keys in the JSON payload.
- New event types added without contract updates.

Remediation:

1. Review the latest NDJSON file.
2. Align the upstream event shape or extend `stream_events.yaml`.
