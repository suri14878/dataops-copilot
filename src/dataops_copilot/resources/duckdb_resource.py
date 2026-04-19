from __future__ import annotations

import duckdb

from dataops_copilot.config import DUCKDB_PATH


def get_conn():
    return duckdb.connect(str(DUCKDB_PATH))
