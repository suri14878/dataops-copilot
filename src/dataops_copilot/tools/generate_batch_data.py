from __future__ import annotations

import random
from datetime import datetime, timedelta

import pandas as pd

from dataops_copilot.config import LANDING_BATCH


def gen_orders_csv(n: int = 2000, days: int = 7) -> str:
    LANDING_BATCH.mkdir(parents=True, exist_ok=True)
    now = datetime.now()
    start = now - timedelta(days=days)

    rows = []
    for order_id in range(1, n + 1):
        order_ts = start + timedelta(seconds=random.randint(0, days * 24 * 3600))
        rows.append(
            {
                "order_id": order_id,
                "user_id": random.randint(1, 800),
                "order_ts": order_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "amount": round(random.uniform(5, 500), 2),
                "status": random.choice(["PLACED", "SHIPPED", "CANCELLED"]),
            }
        )

    frame = pd.DataFrame(rows)
    path = LANDING_BATCH / f"orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    frame.to_csv(path, index=False)
    print(f"Wrote batch landing file: {path}")
    return str(path)


if __name__ == "__main__":
    gen_orders_csv()
