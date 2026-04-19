# Orders Pipeline Runbook

## Pipeline overview

- `bronze_orders_batch` ingests newly dropped `orders_*.csv` files from `data/landing`.
- `silver_orders` enforces typing, deduplicates on `order_id`, normalizes fields, and validates the dataset against `orders.yaml`.
- `gold_daily_kpis` produces daily aggregates and cancellation rates for monitoring.

## Common failures

### Contract validation failed in `silver_orders`

Possible causes:

- An unexpected `status` value arrived.
- A required column is missing or contains nulls.
- Duplicate `order_id` values appeared in the same incremental batch.
- Timestamps were malformed and became null after parsing.

Remediation:

1. Inspect the latest landing file and compare it against `data/contracts/orders.yaml`.
2. Confirm whether the data issue is invalid input or a business rule change.
3. Update the contract only if the business definition truly changed.
4. Re-run Bronze then Silver after correcting the issue.

## What to inspect first

- Dagster logs for `[QUALITY]` entries
- DuckDB `run_metrics` and `quality_checks` tables
- The latest Bronze and Silver parquet outputs
