from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
import yaml

from dataops_copilot.config import CONTRACTS


@dataclass
class QualityResult:
    passed: bool
    checks: list[tuple[str, bool, str]]
    null_rate: float
    freshness_hours: float | None


def load_contract(dataset: str) -> dict[str, Any]:
    path = CONTRACTS / f"{dataset}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"Missing contract: {path}")
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _check_not_null(df: pd.DataFrame, cols: list[str]) -> tuple[bool, str]:
    missing = [col for col in cols if col not in df.columns]
    if missing:
        return False, f"Missing columns for not_null: {missing}"
    null_counts = {col: int(df[col].isna().sum()) for col in cols}
    return all(count == 0 for count in null_counts.values()), f"Null counts: {null_counts}"


def _check_allowed_values(df: pd.DataFrame, allowed_map: dict[str, list[Any]]) -> tuple[bool, str]:
    for column, allowed in allowed_map.items():
        if column not in df.columns:
            return False, f"Missing column for allowed_values: {column}"
        actual = set(df[column].dropna().astype(str).unique())
        invalid = sorted(actual - set(map(str, allowed)))
        if invalid:
            return False, f"{column} has unexpected values: {invalid}; allowed={allowed}"
    return True, "All allowed_values checks passed."


def _check_pk_uniqueness(df: pd.DataFrame, pk: str) -> tuple[bool, str]:
    if pk not in df.columns:
        return False, f"Missing primary key column: {pk}"
    dupes = int(df.duplicated(subset=[pk]).sum())
    return dupes == 0, f"Duplicate {pk} count: {dupes}"


def _check_min_value(df: pd.DataFrame, minimums: dict[str, float]) -> tuple[bool, str]:
    for column, minimum in minimums.items():
        if column not in df.columns:
            return False, f"Missing column for min_value: {column}"
        invalid = int((df[column] < minimum).sum())
        if invalid:
            return False, f"{column} has {invalid} rows below minimum={minimum}"
    return True, "All min_value checks passed."


def _check_freshness(df: pd.DataFrame, timestamp_col: str, max_age_hours: float) -> tuple[bool, str, float | None]:
    if timestamp_col not in df.columns:
        return False, f"Missing timestamp column for freshness: {timestamp_col}", None
    ts = pd.to_datetime(df[timestamp_col], errors="coerce")
    latest = ts.max()
    if pd.isna(latest):
        return False, "No valid timestamps available for freshness check.", None
    age_hours = round((pd.Timestamp.utcnow().tz_localize(None) - latest).total_seconds() / 3600, 3)
    return age_hours <= max_age_hours, f"Freshness age_hours={age_hours}, threshold={max_age_hours}", age_hours


def validate_df(dataset: str, df: pd.DataFrame) -> QualityResult:
    contract = load_contract(dataset)
    constraints = contract.get("constraints", {})
    checks: list[tuple[str, bool, str]] = []

    not_null_cols = constraints.get("not_null", [])
    if not_null_cols:
        checks.append(("not_null", *_check_not_null(df, not_null_cols)))

    allowed_values = constraints.get("allowed_values", {})
    if allowed_values:
        checks.append(("allowed_values", *_check_allowed_values(df, allowed_values)))

    min_values = constraints.get("min_value", {})
    if min_values:
        checks.append(("min_value", *_check_min_value(df, min_values)))

    pk = contract.get("primary_key")
    if pk:
        checks.append(("primary_key_uniqueness", *_check_pk_uniqueness(df, pk)))

    freshness_hours = None
    freshness_threshold = constraints.get("freshness_hours")
    timestamp_candidates = [col for col in ["order_ts", "event_ts", "ingestion_ts"] if col in df.columns]
    if freshness_threshold and timestamp_candidates:
        ok, details, freshness_hours = _check_freshness(df, timestamp_candidates[0], float(freshness_threshold))
        checks.append(("freshness", ok, details))

    total_cells = max(int(df.shape[0] * max(df.shape[1], 1)), 1)
    null_rate = round(float(df.isna().sum().sum()) / total_cells, 6)

    return QualityResult(
        passed=all(ok for _, ok, _ in checks) if checks else True,
        checks=checks,
        null_rate=null_rate,
        freshness_hours=freshness_hours,
    )
