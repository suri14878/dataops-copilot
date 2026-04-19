from dagster import Definitions

from dataops_copilot.pipelines.assets_bronze import bronze_orders_batch, bronze_stream_events
from dataops_copilot.pipelines.assets_gold import gold_daily_kpis, gold_operational_summary
from dataops_copilot.pipelines.assets_silver import silver_orders, silver_stream_events

defs = Definitions(
    assets=[
        bronze_orders_batch,
        bronze_stream_events,
        silver_orders,
        silver_stream_events,
        gold_daily_kpis,
        gold_operational_summary,
    ]
)
