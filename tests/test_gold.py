"""engines/spark/transforms/gold.py.

The timings below are chosen so the pickup anchor is observable: an order is placed at
11:50 and picked up at 12:10, so the 15-minute feature window is [11:55, 12:10]. The
order's own placed_at (11:50) therefore falls *outside* its window -- which is exactly what
proves the features are anchored on picked_up_at and not on placed_at. The two instants
also straddle an hour boundary, so `hour` distinguishes the two anchors too.
"""

from __future__ import annotations

import pytest

from engines.spark.transforms.gold import (
    build_dasher_eta_features,
    build_order_fulfillment,
    build_zone_daily_kpis,
)
from engines.spark.transforms.silver_facts import Status
from tests.helpers import (
    DASHER_DIM_SCHEMA,
    MERCHANT_DIM_SCHEMA,
    ORDER_EVENT_SCHEMA,
    TELEMETRY_SCHEMA,
    naive,
    order_lifecycle,
    telemetry_ping,
    ts,
)

PLACED = ts(minutes=-10)      # 11:50
CONFIRMED = ts(minutes=-7)    # 11:53
PICKED_UP = ts(minutes=10)    # 12:10  -> window is [11:55, 12:10]
DELIVERED = ts(minutes=25)    # 12:25  -> delivery_duration_mins == 15.0

WINDOW_START = ts(minutes=-5)  # 11:55, exactly PICKED_UP - 15m


@pytest.fixture
def merchants_df(spark):
    return spark.createDataFrame(
        [("m_001", "Spice Route", "indian", "zone_001", 18)], MERCHANT_DIM_SCHEMA
    )


@pytest.fixture
def dashers_df(spark):
    return spark.createDataFrame(
        [
            ("d_001", "Asha", "zone_001", "scooter"),
            ("d_002", "Bo", "zone_001", "car"),
            ("d_003", "Cy", "zone_001", "bicycle"),
        ],
        DASHER_DIM_SCHEMA,
    )


def _events(spark, rows):
    return spark.createDataFrame(rows, ORDER_EVENT_SCHEMA)


def _telemetry(spark, rows):
    return spark.createDataFrame(rows, TELEMETRY_SCHEMA)


def _fulfillment(spark, merchants_df, dashers_df, rows):
    return build_order_fulfillment(_events(spark, rows), merchants_df, dashers_df)


def _delivered_order(order_id="o_1", **kw):
    return order_lifecycle(
        order_id,
        placed=PLACED,
        confirmed=CONFIRMED,
        picked_up=PICKED_UP,
        delivered=DELIVERED,
        **kw,
    )


# --- build_order_fulfillment --------------------------------------------------------


def test_fulfillment_pivots_lifecycle_into_milestones(spark, merchants_df, dashers_df):
    out = _fulfillment(spark, merchants_df, dashers_df, _delivered_order()).collect()

    assert len(out) == 1
    row = out[0]
    assert row["final_status"] == Status.DELIVERED
    assert row["placed_at"] == naive(PLACED)
    assert row["picked_up_at"] == naive(PICKED_UP)
    assert row["delivery_duration_mins"] == pytest.approx(15.0)
    assert row["prep_duration_mins"] == pytest.approx(17.0)
    assert row["total_fulfillment_mins"] == pytest.approx(35.0)
    assert row["merchant_name"] == "Spice Route"
    assert row["cuisine_type"] == "indian"
    assert row["vehicle_type"] == "scooter"


def test_fulfillment_marks_cancelled_orders_with_null_durations(
    spark, merchants_df, dashers_df
):
    rows = order_lifecycle("o_cancel", placed=PLACED, cancelled=ts(minutes=-2))

    row = _fulfillment(spark, merchants_df, dashers_df, rows).collect()[0]

    assert row["final_status"] == Status.CANCELLED
    assert row["delivered_at"] is None
    assert row["delivery_duration_mins"] is None
    assert row["total_fulfillment_mins"] is None


def test_fulfillment_marks_unfinished_orders_in_progress(
    spark, merchants_df, dashers_df
):
    rows = order_lifecycle("o_open", placed=PLACED, confirmed=CONFIRMED)

    row = _fulfillment(spark, merchants_df, dashers_df, rows).collect()[0]

    assert row["final_status"] == Status.IN_PROGRESS
    assert row["picked_up_at"] is None


def test_fulfillment_reports_inverted_timestamps_as_negative_duration(
    spark, merchants_df, dashers_df
):
    """By design: build_order_fulfillment subtracts without guarding.

    The negative value is the signal; the guards live downstream in
    build_zone_daily_kpis (averages) and build_dasher_eta_features (row filter).
    """
    rows = order_lifecycle(
        "o_inverted",
        placed=PLACED,
        confirmed=CONFIRMED,
        picked_up=PICKED_UP,
        delivered=ts(minutes=5),  # 12:05, five minutes *before* pickup
    )

    row = _fulfillment(spark, merchants_df, dashers_df, rows).collect()[0]

    assert row["delivery_duration_mins"] == pytest.approx(-5.0)


# --- build_zone_daily_kpis ----------------------------------------------------------


def test_zone_kpis_exclude_negative_durations_from_averages(
    spark, merchants_df, dashers_df
):
    """The inverted order's -5.0 must not drag avg_delivery_mins below the real 15.0."""
    rows = _delivered_order("o_good") + order_lifecycle(
        "o_inverted",
        placed=PLACED,
        confirmed=CONFIRMED,
        picked_up=PICKED_UP,
        delivered=ts(minutes=5),
    )

    row = build_zone_daily_kpis(
        _fulfillment(spark, merchants_df, dashers_df, rows)
    ).collect()[0]

    assert row["avg_delivery_mins"] == pytest.approx(15.0), "unguarded this would be 5.0"
    assert row["total_orders"] == 2


def test_zone_kpis_exclude_negative_prep_and_total_from_averages(
    spark, merchants_df, dashers_df
):
    rows = _delivered_order("o_good") + order_lifecycle(
        "o_backwards",
        placed=ts(minutes=30),      # placed after everything else
        confirmed=ts(minutes=20),
        picked_up=PICKED_UP,
        delivered=DELIVERED,
    )

    row = build_zone_daily_kpis(
        _fulfillment(spark, merchants_df, dashers_df, rows)
    ).collect()[0]

    assert row["avg_prep_mins"] == pytest.approx(17.0)
    assert row["avg_total_fulfillment_mins"] == pytest.approx(35.0)


def test_zone_kpis_cancelled_orders_do_not_shift_delivery_average(
    spark, merchants_df, dashers_df
):
    """Cancelled orders have NULL durations, and avg skips NULLs -- assert that holds."""
    rows = _delivered_order("o_good") + order_lifecycle(
        "o_cancel", placed=PLACED, cancelled=ts(minutes=-2)
    )

    row = build_zone_daily_kpis(
        _fulfillment(spark, merchants_df, dashers_df, rows)
    ).collect()[0]

    assert row["avg_delivery_mins"] == pytest.approx(15.0)
    assert row["delivered_orders"] == 1
    assert row["cancelled_orders"] == 1
    assert row["cancellation_rate"] == pytest.approx(0.5)


def test_zone_kpis_count_each_final_status(spark, merchants_df, dashers_df):
    rows = (
        _delivered_order("o_done")
        + order_lifecycle("o_cancel", placed=PLACED, cancelled=ts(minutes=-2))
        + order_lifecycle("o_open", placed=PLACED, confirmed=CONFIRMED)
    )

    row = build_zone_daily_kpis(
        _fulfillment(spark, merchants_df, dashers_df, rows)
    ).collect()[0]

    assert (row["total_orders"], row["delivered_orders"]) == (3, 1)
    assert (row["cancelled_orders"], row["in_progress_orders"]) == (1, 1)


# --- build_dasher_eta_features: point-in-time correctness ---------------------------


def _features(spark, merchants_df, dashers_df, order_rows, telemetry_rows):
    return build_dasher_eta_features(
        _fulfillment(spark, merchants_df, dashers_df, order_rows),
        _telemetry(spark, telemetry_rows),
    )


def test_eta_features_anchor_hour_and_dow_on_pickup_not_placement(
    spark, merchants_df, dashers_df
):
    """placed_at is 11:50 and picked_up_at is 12:10, so hour must be 12."""
    row = _features(spark, merchants_df, dashers_df, _delivered_order(), []).collect()[0]

    assert PLACED.hour == 11 and PICKED_UP.hour == 12, "fixture must straddle the hour"
    assert row["hour"] == 12
    assert row["placed_at"] == naive(PLACED), "placed_at stays in the output for train_eta's sort"


def test_eta_features_include_telemetry_inside_the_pickup_window(
    spark, merchants_df, dashers_df
):
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", ts(minutes=0)),   # 12:00
        telemetry_ping("d_002", "zone_001", "AVAILABLE", ts(minutes=5)),     # 12:05
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 2
    assert row["zone_busy_dashers_15m"] == 1
    assert row["zone_available_dashers_15m"] == 1
    assert row["dasher_pings_15m"] == 1, "only d_001 is the assigned dasher"


def test_eta_features_exclude_telemetry_after_pickup(spark, merchants_df, dashers_df):
    """No future leakage: a ping one minute after pickup is not knowable at pickup."""
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", ts(minutes=11)),  # 12:11
        telemetry_ping("d_002", "zone_001", "AVAILABLE", ts(minutes=30)),    # 12:30
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 0
    assert row["dasher_pings_15m"] == 0


def test_eta_features_exclude_telemetry_older_than_fifteen_minutes(
    spark, merchants_df, dashers_df
):
    """11:50 is the order's own placed_at and is outside [11:55, 12:10] -- the anchor check."""
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", PLACED),          # 11:50
        telemetry_ping("d_002", "zone_001", "AVAILABLE", ts(minutes=-30)),   # 11:30
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 0, "pickup-anchored, so placed_at is too old"
    assert row["dasher_pings_15m"] == 0


def test_eta_features_window_boundaries_are_inclusive(spark, merchants_df, dashers_df):
    """`>=` on the lower bound and `<=` on pickup, so both edge pings count."""
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", WINDOW_START),  # exactly -15m
        telemetry_ping("d_002", "zone_001", "AVAILABLE", PICKED_UP),       # exactly pickup
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 2
    assert row["dasher_pings_15m"] == 1


def test_eta_features_resolve_each_dasher_to_their_latest_status_in_window(
    spark, merchants_df, dashers_df
):
    telemetry = [
        telemetry_ping("d_002", "zone_001", "AVAILABLE", ts(minutes=0)),
        telemetry_ping("d_002", "zone_001", "ON_DELIVERY", ts(minutes=8)),  # later wins
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 1, "one dasher, counted once"
    assert row["zone_busy_dashers_15m"] == 1
    assert row["zone_available_dashers_15m"] == 0


def test_eta_features_count_competing_orders_in_the_pickup_window(
    spark, merchants_df, dashers_df
):
    rows = (
        _delivered_order("o_1")
        # placed 12:00, inside [11:55, 12:10]
        + order_lifecycle("o_inside", placed=ts(minutes=0), confirmed=ts(minutes=2))
        # placed 12:11, after pickup
        + order_lifecycle("o_after", placed=ts(minutes=11))
        # placed 11:40, more than 15m before pickup
        + order_lifecycle("o_stale", placed=ts(minutes=-20))
    )

    out = {
        row["order_id"]: row
        for row in _features(spark, merchants_df, dashers_df, rows, []).collect()
    }

    assert set(out) == {"o_1"}, "only the DELIVERED order yields a feature row"
    assert out["o_1"]["zone_recent_orders_15m"] == 1, "o_inside only"


def test_eta_features_exclude_the_order_itself_from_zone_demand(
    spark, merchants_df, dashers_df
):
    """With a pickup anchor an order's own placed_at usually sits inside its own window."""
    rows = order_lifecycle(
        "o_self",
        placed=ts(minutes=0),       # 12:00, inside [11:55, 12:05]
        confirmed=ts(minutes=1),
        picked_up=ts(minutes=5),    # 12:05
        delivered=ts(minutes=20),
    )

    row = _features(spark, merchants_df, dashers_df, rows, []).collect()[0]

    # 12:00 is inside [11:50, 12:05], so only the self-exclusion predicate keeps it out.
    assert row["zone_recent_orders_15m"] == 0, "must not count itself as competing demand"


def test_eta_features_only_count_telemetry_from_the_same_zone(
    spark, merchants_df, dashers_df
):
    telemetry = [
        telemetry_ping("d_002", "zone_001", "AVAILABLE", ts(minutes=0)),
        telemetry_ping("d_003", "zone_999", "AVAILABLE", ts(minutes=0)),
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_active_dashers_15m"] == 1


# --- build_dasher_eta_features: guarded division and row filtering ------------------


def test_eta_features_demand_supply_ratio_is_null_when_no_available_dashers(
    spark, merchants_df, dashers_df
):
    """Everyone busy -> available == 0 -> NULL ratio, not infinity and not an error."""
    rows = _delivered_order("o_1") + order_lifecycle(
        "o_other", placed=ts(minutes=0)
    )
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", ts(minutes=0)),
        telemetry_ping("d_002", "zone_001", "ON_DELIVERY", ts(minutes=1)),
    ]

    row = {
        r["order_id"]: r
        for r in _features(spark, merchants_df, dashers_df, rows, telemetry).collect()
    }["o_1"]

    assert row["zone_available_dashers_15m"] == 0
    assert row["zone_recent_orders_15m"] == 1, "there is demand to divide"
    assert row["zone_demand_supply_ratio"] is None


def test_eta_features_utilization_rate_is_null_when_no_active_dashers(
    spark, merchants_df, dashers_df
):
    row = _features(spark, merchants_df, dashers_df, _delivered_order(), []).collect()[0]

    assert row["zone_active_dashers_15m"] == 0
    assert row["zone_utilization_rate_15m"] is None
    assert row["dasher_busy_ping_ratio_15m"] is None, "no pings -> guarded ratio is NULL"


def test_eta_features_ratios_are_rounded_to_four_decimals(
    spark, merchants_df, dashers_df
):
    telemetry = [
        telemetry_ping("d_001", "zone_001", "ON_DELIVERY", ts(minutes=0)),
        telemetry_ping("d_002", "zone_001", "ON_DELIVERY", ts(minutes=1)),
        telemetry_ping("d_003", "zone_001", "AVAILABLE", ts(minutes=2)),
    ]

    row = _features(
        spark, merchants_df, dashers_df, _delivered_order(), telemetry
    ).collect()[0]

    assert row["zone_utilization_rate_15m"] == 0.6667, "2/3 to 4 dp"


def test_eta_features_skip_orders_that_were_not_delivered(
    spark, merchants_df, dashers_df
):
    rows = order_lifecycle(
        "o_cancel", placed=PLACED, picked_up=PICKED_UP, cancelled=ts(minutes=20)
    )

    assert _features(spark, merchants_df, dashers_df, rows, []).collect() == []


def test_eta_features_skip_orders_without_a_pickup(spark, merchants_df, dashers_df):
    rows = order_lifecycle(
        "o_nopickup", placed=PLACED, confirmed=CONFIRMED, delivered=DELIVERED
    )

    assert _features(spark, merchants_df, dashers_df, rows, []).collect() == []


def test_eta_features_skip_orders_with_negative_durations(
    spark, merchants_df, dashers_df
):
    """The row filter the KPI guard mirrors: inverted orders never reach training."""
    rows = order_lifecycle(
        "o_inverted",
        placed=PLACED,
        confirmed=CONFIRMED,
        picked_up=PICKED_UP,
        delivered=ts(minutes=5),  # before pickup
    )

    assert _features(spark, merchants_df, dashers_df, rows, []).collect() == []


def test_eta_features_zero_fill_missing_counts(spark, merchants_df, dashers_df):
    """A left join with no telemetry must coalesce to 0, not leave NULLs for LightGBM."""
    row = _features(spark, merchants_df, dashers_df, _delivered_order(), []).collect()[0]

    for name in (
        "zone_active_dashers_15m",
        "zone_available_dashers_15m",
        "zone_busy_dashers_15m",
        "zone_recent_orders_15m",
        "dasher_pings_15m",
    ):
        assert row[name] == 0, f"{name} should be zero-filled"
