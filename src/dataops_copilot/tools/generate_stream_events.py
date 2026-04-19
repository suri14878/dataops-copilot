from __future__ import annotations

import json
import random
from datetime import datetime, timedelta

from dataops_copilot.config import LANDING_STREAM

EVENT_TYPES = {
    "PLACED": "ORDER_PLACED",
    "SHIPPED": "ORDER_SHIPPED",
    "CANCELLED": "ORDER_CANCELLED",
}


def gen_stream_events(events: int = 500, window_minutes: int = 30) -> str:
    LANDING_STREAM.mkdir(parents=True, exist_ok=True)
    now = datetime.now()
    window_end = now
    window_start = now - timedelta(minutes=window_minutes)

    rows = []
    for idx in range(events):
        status = random.choice(["PLACED", "SHIPPED", "CANCELLED"])
        event_ts = window_start + timedelta(seconds=random.randint(0, window_minutes * 60))
        rows.append(
            {
                "event_id": f"evt_{now.strftime('%Y%m%d%H%M%S')}_{idx:04d}",
                "order_id": random.randint(1, 2500),
                "event_ts": event_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "event_type": EVENT_TYPES[status],
                "status": status,
                "window_start": window_start.strftime("%Y-%m-%d %H:%M:%S"),
                "window_end": window_end.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    path = LANDING_STREAM / f"events_{now.strftime('%Y%m%d_%H%M%S')}.jsonl"
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")

    print(f"Wrote streaming window file: {path}")
    return str(path)


if __name__ == "__main__":
    gen_stream_events()
