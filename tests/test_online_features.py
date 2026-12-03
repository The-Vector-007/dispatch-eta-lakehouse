"""engines/spark/transforms/online_features.py -- the finalize_* functions.

Scope note: only the finalize_* half is covered. The build_*_stream functions require a
streaming source, and build_dasher_activity_stream additionally cannot accept a plain
DataFrame at all -- its `col("timestamp")` resolves only because Spark's
ResolveMissingReferences lifts `timestamp` out of the Kafka source relation, so against a
bare DataFrame it is an unresolved column.
"""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from engines.spark.transforms.online_features import (
    finalize_dasher_activity_batch,
    finalize_zone_demand_batch,
    finalize_zone_supply_batch,
)
from tests.helpers import ts

DASHER_WINDOWED_SCHEMA = StructType(
    [
        StructField("window_end", TimestampType()),
        StructField("dasher_id", StringType()),
        StructField("dasher_pings_15m", LongType()),
        StructField("busy_pings", LongType()),
    ]
)

ZONE_DEMAND_WINDOWED_SCHEMA = StructType(
    [
        StructField("window_end", TimestampType()),
        StructField("zone_id", StringType()),
        StructField("zone_recent_orders_15m", IntegerType()),
    ]
)

PING_SCHEMA = StructType(
    [
        StructField("event_timestamp", TimestampType()),
        StructField("dasher_id", StringType()),
        StructField("status", StringType()),
    ]
)

ZONE_SUPPLY_WINDOWED_SCHEMA = StructType(
    [
        StructField("window_end", TimestampType()),
        StructField("zone_id", StringType()),
        StructField("pings", ArrayType(PING_SCHEMA)),
    ]
)


def _by(rows, key):
    return {row[key]: row for row in rows}


# --- finalize_dasher_activity_batch -------------------------------------------------


def test_dasher_activity_keeps_only_the_newest_window_per_dasher(spark):
    df = spark.createDataFrame(
        [
            (ts(minutes=-2), "d_001", 10, 5),   # stale
            (ts(), "d_001", 4, 1),              # newest for d_001
            (ts(minutes=-5), "d_002", 8, 8),    # only row for d_002
        ],
        DASHER_WINDOWED_SCHEMA,
    )

    rows = _by(finalize_dasher_activity_batch(df).collect(), "dasher_id")

    assert set(rows) == {"d_001", "d_002"}
    assert rows["d_001"]["dasher_pings_15m"] == 4
    assert rows["d_001"]["updated_at"] == int(ts().timestamp())
    assert rows["d_002"]["dasher_pings_15m"] == 8


def test_dasher_activity_ratio_is_rounded_to_four_decimals(spark):
    df = spark.createDataFrame(
        [(ts(), "d_001", 3, 1), (ts(), "d_002", 4, 3)], DASHER_WINDOWED_SCHEMA
    )

    rows = _by(finalize_dasher_activity_batch(df).collect(), "dasher_id")

    assert rows["d_001"]["dasher_busy_ping_ratio_15m"] == 0.3333
    assert rows["d_002"]["dasher_busy_ping_ratio_15m"] == 0.75


def test_dasher_activity_ratio_is_null_when_no_pings(spark):
    """Guarded division: zero pings yields NULL, never a divide-by-zero or infinity."""
    df = spark.createDataFrame([(ts(), "d_001", 0, 0)], DASHER_WINDOWED_SCHEMA)

    row = finalize_dasher_activity_batch(df).collect()[0]

    assert row["dasher_pings_15m"] == 0
    assert row["dasher_busy_ping_ratio_15m"] is None


def test_dasher_activity_emits_epoch_updated_at(spark):
    df = spark.createDataFrame([(ts(hours=-1), "d_001", 2, 1)], DASHER_WINDOWED_SCHEMA)

    row = finalize_dasher_activity_batch(df).collect()[0]

    assert row["updated_at"] == int(ts(hours=-1).timestamp())
    assert isinstance(row["updated_at"], int)


def test_dasher_activity_output_columns_match_the_redis_contract(spark):
    df = spark.createDataFrame([(ts(), "d_001", 2, 1)], DASHER_WINDOWED_SCHEMA)

    assert finalize_dasher_activity_batch(df).columns == [
        "dasher_id",
        "dasher_pings_15m",
        "dasher_busy_ping_ratio_15m",
        "updated_at",
    ]


# --- finalize_zone_demand_batch -----------------------------------------------------


def test_zone_demand_keeps_only_the_newest_window_per_zone(spark):
    df = spark.createDataFrame(
        [
            (ts(minutes=-3), "zone_001", 11),
            (ts(), "zone_001", 7),
            (ts(minutes=-1), "zone_002", 2),
        ],
        ZONE_DEMAND_WINDOWED_SCHEMA,
    )

    rows = _by(finalize_zone_demand_batch(df).collect(), "zone_id")

    assert set(rows) == {"zone_001", "zone_002"}
    assert rows["zone_001"]["zone_recent_orders_15m"] == 7, "newest window, exact count"
    assert rows["zone_002"]["zone_recent_orders_15m"] == 2
    assert rows["zone_001"]["updated_at"] == int(ts().timestamp())


def test_zone_demand_output_columns_match_the_redis_contract(spark):
    df = spark.createDataFrame([(ts(), "zone_001", 3)], ZONE_DEMAND_WINDOWED_SCHEMA)

    assert finalize_zone_demand_batch(df).columns == [
        "zone_id",
        "zone_recent_orders_15m",
        "updated_at",
    ]


# --- finalize_zone_supply_batch -----------------------------------------------------


def test_zone_supply_resolves_each_dasher_to_their_latest_status(spark):
    """d_001 pings AVAILABLE then ON_DELIVERY; only the later status counts."""
    pings = [
        (ts(minutes=-10), "d_001", "AVAILABLE"),
        (ts(minutes=-1), "d_001", "ON_DELIVERY"),
        (ts(minutes=-9), "d_002", "ON_DELIVERY"),
        (ts(minutes=-2), "d_002", "AVAILABLE"),
        (ts(minutes=-5), "d_003", "AVAILABLE"),
    ]
    df = spark.createDataFrame(
        [(ts(), "zone_001", pings)], ZONE_SUPPLY_WINDOWED_SCHEMA
    )

    row = finalize_zone_supply_batch(df).collect()[0]

    assert row["zone_active_dashers_15m"] == 3, "every active dasher retained, not deduped away"
    assert row["zone_busy_dashers_15m"] == 1, "only d_001 is latest-ON_DELIVERY"
    assert row["zone_available_dashers_15m"] == 2


def test_zone_supply_available_plus_busy_equals_active(spark):
    """Holds while every resolved status is AVAILABLE or ON_DELIVERY.

    A third status would be counted by count("dasher_id") but by neither sum(when(...)),
    so the invariant is specific to the two contract statuses -- see
    contracts/schemas.json. Asserted here with contract statuses only, on purpose.
    """
    pings = [
        (ts(minutes=-4), "d_001", "AVAILABLE"),
        (ts(minutes=-4), "d_002", "ON_DELIVERY"),
        (ts(minutes=-4), "d_003", "ON_DELIVERY"),
        (ts(minutes=-4), "d_004", "AVAILABLE"),
    ]
    df = spark.createDataFrame([(ts(), "zone_001", pings)], ZONE_SUPPLY_WINDOWED_SCHEMA)

    row = finalize_zone_supply_batch(df).collect()[0]

    assert (
        row["zone_available_dashers_15m"] + row["zone_busy_dashers_15m"]
        == row["zone_active_dashers_15m"]
        == 4
    )


def test_zone_supply_utilization_rate_is_busy_over_active(spark):
    pings = [
        (ts(minutes=-4), "d_001", "ON_DELIVERY"),
        (ts(minutes=-4), "d_002", "ON_DELIVERY"),
        (ts(minutes=-4), "d_003", "AVAILABLE"),
    ]
    df = spark.createDataFrame([(ts(), "zone_001", pings)], ZONE_SUPPLY_WINDOWED_SCHEMA)

    row = finalize_zone_supply_batch(df).collect()[0]

    assert row["zone_utilization_rate_15m"] == 0.6667, "2/3 rounded to 4 dp"


def test_zone_supply_keeps_only_the_newest_window_per_zone(spark):
    stale = [(ts(minutes=-20), "d_009", "AVAILABLE")]
    fresh = [(ts(minutes=-1), "d_001", "ON_DELIVERY")]
    df = spark.createDataFrame(
        [
            (ts(minutes=-5), "zone_001", stale),
            (ts(), "zone_001", fresh),
        ],
        ZONE_SUPPLY_WINDOWED_SCHEMA,
    )

    rows = finalize_zone_supply_batch(df).collect()

    assert len(rows) == 1
    assert rows[0]["zone_active_dashers_15m"] == 1
    assert rows[0]["zone_busy_dashers_15m"] == 1, "d_001 from the newest window, not d_009"
    assert rows[0]["updated_at"] == int(ts().timestamp())


def test_zone_supply_handles_multiple_zones_independently(spark):
    df = spark.createDataFrame(
        [
            (ts(), "zone_001", [(ts(minutes=-2), "d_001", "ON_DELIVERY")]),
            (ts(), "zone_002", [(ts(minutes=-2), "d_002", "AVAILABLE")]),
        ],
        ZONE_SUPPLY_WINDOWED_SCHEMA,
    )

    rows = _by(finalize_zone_supply_batch(df).collect(), "zone_id")

    assert rows["zone_001"]["zone_utilization_rate_15m"] == 1.0
    assert rows["zone_002"]["zone_utilization_rate_15m"] == 0.0


def test_zone_supply_output_columns_match_the_redis_contract(spark):
    df = spark.createDataFrame(
        [(ts(), "zone_001", [(ts(minutes=-1), "d_001", "AVAILABLE")])],
        ZONE_SUPPLY_WINDOWED_SCHEMA,
    )

    assert finalize_zone_supply_batch(df).columns == [
        "zone_id",
        "zone_active_dashers_15m",
        "zone_available_dashers_15m",
        "zone_busy_dashers_15m",
        "zone_utilization_rate_15m",
        "updated_at",
    ]
