"""ml/features.py and ml/predict_eta.py.

Only test_spark_dayofweek_matches_spark needs Spark; the rest is pure pandas plus a
LightGBM model trained into a tmp dir, so there is nothing external to reach.
"""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F

from ml.features import (
    CATEGORICAL_FEATURES,
    FEATURE_COLUMNS,
    NUMERIC_FEATURES,
    REDIS_COUNT_DEFAULTS,
    REDIS_RATIO_FEATURES,
    build_feature_frame,
    parse_redis_float,
    spark_dayofweek,
)
from ml.predict_eta import ETAPredictor
from tests.helpers import BASE_TS, UTC


# --- spark_dayofweek ----------------------------------------------------------------


def test_spark_dayofweek_matches_spark_across_a_full_week(spark):
    """Sunday=1 .. Saturday=7, checked against Spark rather than restated by hand."""
    days = [dt.datetime(2026, 12, 6, 9, 30, tzinfo=UTC) + dt.timedelta(days=i)
            for i in range(7)]  # 2026-12-06 is a Sunday, so this spans every weekday

    # Carry an index and sort on it rather than keying on the timestamp: PySpark returns
    # session-local naive datetimes, so the collected value never equals the tz-aware input.
    rows = (
        spark.createDataFrame(list(enumerate(days)), "idx int, d timestamp")
        .select("idx", F.dayofweek("d").alias("dow"))
        .orderBy("idx")
        .collect()
    )
    spark_dow = [row["dow"] for row in rows]

    assert sorted(spark_dow) == [1, 2, 3, 4, 5, 6, 7], "fixture must cover all 7 weekdays"
    assert [spark_dayofweek(day) for day in days] == spark_dow


def test_spark_dayofweek_is_naive_tolerant():
    """A naive datetime is treated as already-UTC rather than raising."""
    assert spark_dayofweek(dt.datetime(2026, 12, 6, 9, 30)) == 1  # Sunday


# --- build_feature_frame ------------------------------------------------------------


def _raw_row(**overrides):
    row = {
        "zone_id": "zone_001",
        "vehicle_type": "scooter",
        "cuisine_type": "indian",
        **{name: 1.0 for name in NUMERIC_FEATURES},
    }
    row.update(overrides)
    return row


def test_build_feature_frame_enforces_exact_column_order():
    X, _ = build_feature_frame(pd.DataFrame([_raw_row()]))
    assert list(X.columns) == FEATURE_COLUMNS


def test_build_feature_frame_casts_decimal_and_strings_to_float64():
    raw = _raw_row(total_amount=Decimal("41.75"), prep_time_baseline_mins="18", hour="13")
    X, _ = build_feature_frame(pd.DataFrame([raw]))

    for name in NUMERIC_FEATURES:
        assert X[name].dtype == np.float64, f"{name} should be float64"
    assert X["total_amount"].iloc[0] == pytest.approx(41.75)
    assert X["prep_time_baseline_mins"].iloc[0] == pytest.approx(18.0)
    assert X["hour"].iloc[0] == pytest.approx(13.0)


def test_build_feature_frame_coerces_unparseable_numerics_to_nan():
    X, _ = build_feature_frame(pd.DataFrame([_raw_row(total_amount="not-a-number")]))
    assert np.isnan(X["total_amount"].iloc[0])


def test_build_feature_frame_learns_vocab_when_none_supplied():
    raw = pd.DataFrame([_raw_row(zone_id="zone_001"), _raw_row(zone_id="zone_002")])
    _, vocab = build_feature_frame(raw)

    assert set(vocab) == set(CATEGORICAL_FEATURES)
    assert vocab["zone_id"] == ["zone_001", "zone_002"]


def test_build_feature_frame_fills_null_categoricals_with_unknown():
    X, vocab = build_feature_frame(pd.DataFrame([_raw_row(zone_id=None)]))
    assert X["zone_id"].iloc[0] == "unknown"
    assert "unknown" in vocab["zone_id"]


def test_build_feature_frame_locks_vocab_and_maps_unseen_category_to_nan():
    """Inference must not invent categories: an unseen zone becomes NaN, not a new code."""
    train = pd.DataFrame([_raw_row(zone_id="zone_001"), _raw_row(zone_id="zone_002")])
    _, vocab = build_feature_frame(train)

    X, returned_vocab = build_feature_frame(
        pd.DataFrame([_raw_row(zone_id="zone_999")]), category_vocab=vocab
    )

    assert list(X["zone_id"].cat.categories) == vocab["zone_id"]
    assert X["zone_id"].isna().all()
    assert returned_vocab["zone_id"] == vocab["zone_id"], "locked vocab is echoed back"


# --- parse_redis_float --------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("3.5", 3.5),
        ("0", 0.0),
        ("-1.25", -1.25),
        ("1e2", 100.0),
    ],
)
def test_parse_redis_float_parses_valid_floats(raw, expected):
    assert parse_redis_float(raw) == pytest.approx(expected)


@pytest.mark.parametrize("raw", [None, "", "None", "NONE", "none", "abc", "1,5"])
def test_parse_redis_float_falls_back_on_missing_or_malformed(raw):
    assert parse_redis_float(raw, default=-7.0) == -7.0
    assert np.isnan(parse_redis_float(raw))


# --- ETAPredictor -------------------------------------------------------------------


@pytest.fixture(scope="session")
def artifact_dir(tmp_path_factory):
    """A real model + metadata so ETAPredictor.__init__ is exercised, not bypassed.

    __init__ requires both files on disk and reads metadata["category_vocab"], so the
    cheapest honest fixture is a genuinely trained 5-tree model over synthetic rows that
    went through the real build_feature_frame.
    """
    import lightgbm as lgb

    target = tmp_path_factory.mktemp("ml-artifacts")
    rng = np.random.default_rng(0)
    size = 40
    raw = pd.DataFrame(
        {
            "zone_id": rng.choice(["zone_001", "zone_002"], size),
            "vehicle_type": rng.choice(["car", "scooter"], size),
            "cuisine_type": rng.choice(["indian", "italian"], size),
            **{name: rng.random(size) * 10.0 for name in NUMERIC_FEATURES},
        }
    )
    X, vocab = build_feature_frame(raw)
    y = rng.random(size) * 30.0

    model = lgb.LGBMRegressor(
        n_estimators=5, num_leaves=3, min_child_samples=2, random_state=0, verbosity=-1
    )
    model.fit(X, y, categorical_feature=CATEGORICAL_FEATURES)
    model.booster_.save_model(str(target / "eta_model.txt"))

    (target / "metadata.json").write_text(
        json.dumps(
            {
                "category_vocab": vocab,
                "feature_columns": FEATURE_COLUMNS,
                "categorical_features": CATEGORICAL_FEATURES,
                "delta_version": 7,
            }
        ),
        encoding="utf-8",
    )
    return target


class _FakePipeline:
    """Stands in for redis.client.Pipeline: queue hgetall calls, replay on execute."""

    def __init__(self, results: list[dict[str, str]]) -> None:
        self._results = results
        self.keys: list[str] = []

    def hgetall(self, key: str) -> None:
        self.keys.append(key)

    def execute(self) -> list[dict[str, str]]:
        return self._results


class _FakeRedis:
    def __init__(self, zone_hash: dict, dasher_hash: dict) -> None:
        self._results = [zone_hash, dasher_hash]
        self.last_pipeline: _FakePipeline | None = None

    def pipeline(self, transaction: bool = True) -> _FakePipeline:
        self.last_pipeline = _FakePipeline(self._results)
        return self.last_pipeline


@pytest.fixture
def predictor(artifact_dir):
    """Real __init__, then swap the two outbound dependencies for stubs."""
    instance = ETAPredictor(artifact_dir=artifact_dir)
    instance.booster = SimpleNamespace(predict=lambda X: np.array([12.5]))
    return instance


def _predict(instance):
    return instance.predict(
        zone_id="zone_001",
        dasher_id="d_001",
        vehicle_type="scooter",
        cuisine_type="indian",
        prep_time_baseline_mins=18.0,
        total_amount=35.0,
        request_time=BASE_TS,
    )


def test_eta_predictor_warm_cache_uses_redis_values(predictor):
    predictor.redis = _FakeRedis(
        zone_hash={
            "zone_active_dashers_15m": "6",
            "zone_available_dashers_15m": "2",
            "zone_busy_dashers_15m": "4",
            "zone_recent_orders_15m": "9",
            "zone_utilization_rate_15m": "0.6667",
            "zone_demand_supply_ratio": "4.5",
        },
        dasher_hash={"dasher_pings_15m": "7", "dasher_busy_ping_ratio_15m": "0.4286"},
    )

    result = _predict(predictor)
    used = result["features_used"]

    assert result["cache_hits"] == {"zone": True, "dasher": True}
    assert used["zone_active_dashers_15m"] == 6.0
    assert used["zone_recent_orders_15m"] == 9.0
    assert used["dasher_pings_15m"] == 7.0
    assert used["zone_demand_supply_ratio"] == pytest.approx(4.5)
    assert used["dasher_busy_ping_ratio_15m"] == pytest.approx(0.4286)
    assert result["predicted_delivery_mins"] == pytest.approx(12.5)
    assert result["model_delta_version"] == 7

    assert predictor.redis.last_pipeline.keys == [
        "feature:zone:zone_001",
        "feature:dasher:d_001",
    ]


def test_eta_predictor_cold_start_uses_defaults(predictor):
    """Empty Redis: counts fall back to 0.0, ratios surface as None rather than NaN."""
    predictor.redis = _FakeRedis(zone_hash={}, dasher_hash={})

    result = _predict(predictor)
    used = result["features_used"]

    assert result["cache_hits"] == {"zone": False, "dasher": False}
    for name, default in REDIS_COUNT_DEFAULTS.items():
        assert used[name] == default == 0.0
    for name in REDIS_RATIO_FEATURES:
        assert used[name] is None, f"{name} should serialise as None, not NaN"
    assert result["predicted_delivery_mins"] == pytest.approx(12.5)


def test_eta_predictor_partial_cache_reports_which_side_hit(predictor):
    predictor.redis = _FakeRedis(zone_hash={}, dasher_hash={"dasher_pings_15m": "3"})

    result = _predict(predictor)

    assert result["cache_hits"] == {"zone": False, "dasher": True}
    assert result["features_used"]["dasher_pings_15m"] == 3.0
    assert result["features_used"]["zone_active_dashers_15m"] == 0.0


def test_eta_predictor_clamps_negative_predictions_to_zero(predictor):
    predictor.redis = _FakeRedis(zone_hash={}, dasher_hash={})
    predictor.booster = SimpleNamespace(predict=lambda X: np.array([-4.0]))

    assert _predict(predictor)["predicted_delivery_mins"] == 0.0


def test_eta_predictor_derives_hour_and_dow_from_request_time(predictor):
    predictor.redis = _FakeRedis(zone_hash={}, dasher_hash={})

    used = _predict(predictor)["features_used"]

    assert used["hour"] == BASE_TS.hour
    assert used["day_of_week"] == spark_dayofweek(BASE_TS)


def test_eta_predictor_requires_artifacts(tmp_path):
    with pytest.raises(FileNotFoundError, match="Model artifacts missing"):
        ETAPredictor(artifact_dir=tmp_path)
