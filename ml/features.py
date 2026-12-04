from datetime import datetime, timezone
import numpy as np
import pandas as pd

TARGET_COLUMN = "delivery_duration_mins"

CATEGORICAL_FEATURES = [
    "zone_id",
    "vehicle_type",
    "cuisine_type",
]

NUMERIC_FEATURES = [
    "prep_time_baseline_mins",
    "total_amount",
    "hour",
    "day_of_week",
    "zone_active_dashers_15m",
    "zone_available_dashers_15m",
    "zone_busy_dashers_15m",
    "zone_utilization_rate_15m",
    "zone_recent_orders_15m",
    "zone_demand_supply_ratio",
    "dasher_pings_15m",
    "dasher_busy_ping_ratio_15m",
]

FEATURE_COLUMNS = CATEGORICAL_FEATURES + NUMERIC_FEATURES

REDIS_COUNT_DEFAULTS = {
    "zone_active_dashers_15m": 0.0,
    "zone_available_dashers_15m": 0.0,
    "zone_busy_dashers_15m": 0.0,
    "zone_recent_orders_15m": 0.0,
    "dasher_pings_15m": 0.0,
}

REDIS_RATIO_FEATURES = {
    "zone_utilization_rate_15m",
    "zone_demand_supply_ratio",
    "dasher_busy_ping_ratio_15m",
}

def spark_dayofweek(dt: datetime) -> int:
    """Match PySpark dayofweek(): Sunday=1, Monday=2, ..., Saturday=7."""
    utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt
    return ((utc_dt.weekday() + 1) % 7) + 1

def build_feature_frame(
    df: pd.DataFrame,
    category_vocab: dict[str, list[str]] | None = None,
) -> tuple[pd.DataFrame, dict[str, list[str]]]:
    """Enforce exact column order, float64 numerics, and locked category vocab."""
    X = pd.DataFrame(index=df.index)
    learned_vocab: dict[str, list[str]] = {}
    
    for col_name in CATEGORICAL_FEATURES:
        series = df[col_name].astype("string").fillna("unknown")
        if category_vocab is not None:
            cats = category_vocab[col_name]
            # Null out unseen values *before* constructing the Categorical. Handing
            # pd.Categorical (or .astype) a non-null value outside `categories` raises
            # Pandas4Warning -- "deprecated and will raise in a future version" -- on
            # exactly the unseen-category case this branch exists to serve. Doing the
            # mapping ourselves keeps the same result (unseen -> NaN) and states the intent.
            known = series.where(series.isin(cats))
            X[col_name] = pd.Categorical(known, categories=cats)
            learned_vocab[col_name] = cats
        else:
            cat_series = series.astype("category")
            X[col_name] = cat_series
            learned_vocab[col_name] = [str(c) for c in cat_series.cat.categories]

    for col_name in NUMERIC_FEATURES:
        X[col_name] = pd.to_numeric(df[col_name], errors="coerce").astype("float64")
        
    return X[FEATURE_COLUMNS], learned_vocab

def build_feature_vector(
    row: dict[str, float | str | None],
    category_vocab: dict[str, list[str]],
) -> np.ndarray:
    """Encode a single feature dict into a (1, N) float64 array for sub-ms LightGBM inference."""
    values: list[float] = []
    for col_name in CATEGORICAL_FEATURES:
        vocab = category_vocab[col_name]
        val = str(row.get(col_name) or "unknown")
        values.append(float(vocab.index(val)) if val in vocab else np.nan)

    for col_name in NUMERIC_FEATURES:
        raw = row.get(col_name)
        values.append(np.nan if raw is None else float(raw))

    return np.asarray([values], dtype=np.float64)


def parse_redis_float(raw: str | None, default: float = np.nan) -> float:
    if raw is None or raw == "" or raw.lower() == "none":
        return default
    try:
        return float(raw)
    except ValueError:
        return default



