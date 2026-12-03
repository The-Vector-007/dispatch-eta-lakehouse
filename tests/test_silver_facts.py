"""engines/spark/transforms/silver_facts.py and the telemetry side of quarantine.py.

The two deduplicate_* functions call dropDuplicatesWithinWatermark, which Spark rejects on
a static DataFrame, so they go through the one-shot file-source stream in tests/helpers.py.
Everything else here is batch-safe.
"""

from __future__ import annotations

import json
from decimal import Decimal

from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from engines.spark.transforms.quarantine import parse_and_route_dasher_telemetry
from engines.spark.transforms.silver_facts import (
    Status,
    deduplicate_order_events,
    deduplicate_telemetry_events,
    extract_order_items,
)
from tests.helpers import (
    ORDER_EVENT_SCHEMA,
    item,
    kafka_raw_df,
    naive,
    order_event,
    run_oneshot_stream,
    ts,
)

# Slim schema for the streaming dedup tests: dedup only reads event_id and the watermark
# column, and leaving `items` out keeps the JSON fixtures free of Decimal encoding.
STREAM_ORDER_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("order_id", StringType()),
        StructField("status", StringType()),
        StructField("event_timestamp", TimestampType()),
    ]
)

STREAM_TELEMETRY_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("dasher_id", StringType()),
        StructField("status", StringType()),
        StructField("event_timestamp", TimestampType()),
    ]
)


def _order_json(event_id: str, order_id: str, status: str, when) -> dict:
    return {
        "event_id": event_id,
        "order_id": order_id,
        "status": status,
        "event_timestamp": when.isoformat(),
    }


# --- deduplicate_order_events -------------------------------------------------------


def test_deduplicate_order_events_drops_repeated_event_id(spark, tmp_path):
    rows = [
        _order_json("e_1", "o_1", "ORDER_PLACED", ts(minutes=-9)),
        _order_json("e_1", "o_1", "ORDER_PLACED", ts(minutes=-8)),  # the 5% dup chaos mode
        _order_json("e_2", "o_1", "MERCHANT_CONFIRMED", ts(minutes=-7)),
    ]

    out = run_oneshot_stream(
        spark,
        rows,
        STREAM_ORDER_SCHEMA,
        deduplicate_order_events,
        tmp_path,
        "dedup_orders_dup",
    )

    assert sorted(row["event_id"] for row in out) == ["e_1", "e_2"]


def test_deduplicate_order_events_keeps_distinct_lifecycle_transitions(spark, tmp_path):
    """Same order, different events: dedup is on event_id, so the whole arc survives."""
    statuses = [
        "ORDER_PLACED",
        "MERCHANT_CONFIRMED",
        "DASHER_ASSIGNED",
        "FOOD_PICKED_UP",
        "DELIVERED",
    ]
    rows = [
        _order_json(f"e_{i}", "o_1", status, ts(minutes=-9 + i))
        for i, status in enumerate(statuses)
    ]

    out = run_oneshot_stream(
        spark,
        rows,
        STREAM_ORDER_SCHEMA,
        deduplicate_order_events,
        tmp_path,
        "dedup_orders_arc",
    )

    assert len(out) == 5
    assert sorted(row["status"] for row in out) == sorted(statuses)


def test_deduplicate_telemetry_events_drops_repeated_event_id(spark, tmp_path):
    rows = [
        {
            "event_id": "t_1",
            "dasher_id": "d_001",
            "status": "AVAILABLE",
            "event_timestamp": ts(minutes=-6).isoformat(),
        },
        {
            "event_id": "t_1",
            "dasher_id": "d_001",
            "status": "AVAILABLE",
            "event_timestamp": ts(minutes=-5).isoformat(),
        },
        {
            "event_id": "t_2",
            "dasher_id": "d_002",
            "status": "ON_DELIVERY",
            "event_timestamp": ts(minutes=-4).isoformat(),
        },
    ]

    out = run_oneshot_stream(
        spark,
        rows,
        STREAM_TELEMETRY_SCHEMA,
        deduplicate_telemetry_events,
        tmp_path,
        "dedup_telemetry",
    )

    assert sorted(row["event_id"] for row in out) == ["t_1", "t_2"]


# --- extract_order_items ------------------------------------------------------------


def test_extract_order_items_explodes_one_row_per_line_item(spark):
    rows = [
        order_event(
            "o_1",
            Status.ORDER_PLACED,
            ts(),
            items=[
                item("mi_001", "Paneer Tikka", 2, "14.00"),
                item("mi_003", "Garlic Naan", 3, "3.75"),
            ],
        )
    ]
    df = spark.createDataFrame(rows, ORDER_EVENT_SCHEMA)

    out = {row["item_id"]: row for row in extract_order_items(df).collect()}

    assert set(out) == {"mi_001", "mi_003"}
    assert out["mi_001"]["line_total"] == Decimal("28.00")
    assert out["mi_003"]["line_total"] == Decimal("11.25")
    assert out["mi_001"]["order_id"] == "o_1"
    assert out["mi_001"]["name"] == "Paneer Tikka"


def test_extract_order_items_drops_empty_items_array(spark):
    """explode on [] yields no rows -- not an error, and not a null line item."""
    df = spark.createDataFrame(
        [order_event("o_empty", Status.ORDER_PLACED, ts(), items=[])],
        ORDER_EVENT_SCHEMA,
    )

    assert extract_order_items(df).collect() == []


def test_extract_order_items_drops_null_items_array(spark):
    df = spark.createDataFrame(
        [order_event("o_null", Status.ORDER_PLACED, ts(), items=None)],
        ORDER_EVENT_SCHEMA,
    )

    assert extract_order_items(df).collect() == []


def test_extract_order_items_ignores_non_placement_events(spark):
    """Only ORDER_PLACED carries the basket; later transitions must not re-explode it."""
    basket = [item("mi_001", "Paneer Tikka", 1, "14.00")]
    df = spark.createDataFrame(
        [
            order_event("o_1", Status.ORDER_PLACED, ts(minutes=-10), items=basket),
            order_event("o_1", Status.DELIVERED, ts(), items=basket),
        ],
        ORDER_EVENT_SCHEMA,
    )

    out = extract_order_items(df).collect()

    assert len(out) == 1, "the DELIVERED event must not produce a second line item"


# --- parse_and_route_dasher_telemetry -----------------------------------------------


def _telemetry_payload(**overrides) -> str:
    payload = {
        "event_id": "t_1",
        "dasher_id": "d_001",
        "zone_id": "zone_001",
        "status": "AVAILABLE",
        "event_timestamp": ts().isoformat(),
    }
    payload.update(overrides)
    return json.dumps(payload)


def test_telemetry_routing_keeps_both_contract_statuses(spark):
    raw = kafka_raw_df(
        spark,
        [
            _telemetry_payload(event_id="t_1", status="AVAILABLE"),
            _telemetry_payload(event_id="t_2", status="ON_DELIVERY", dasher_id="d_002"),
        ],
        topic="dasher_telemetry",
    )

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert quarantine_df.collect() == []
    statuses = {row["event_id"]: row["status"] for row in valid_df.collect()}
    assert statuses == {"t_1": "AVAILABLE", "t_2": "ON_DELIVERY"}


def test_telemetry_routing_parses_event_timestamp_to_a_timestamp(spark):
    raw = kafka_raw_df(spark, [_telemetry_payload()], topic="dasher_telemetry")

    valid_df, _ = parse_and_route_dasher_telemetry(raw)

    assert dict(valid_df.dtypes)["event_timestamp"] == "timestamp"
    assert valid_df.collect()[0]["event_timestamp"] == naive(ts())


def test_telemetry_routing_quarantines_malformed_json(spark):
    truncated = '{"event_id": "t_9", "dasher_i'
    raw = kafka_raw_df(spark, [truncated], topic="dasher_telemetry")

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert valid_df.collect() == []
    row = quarantine_df.collect()[0]
    assert row["failure_reason"] == "MALFORMED_JSON"
    assert row["raw_payload"] == truncated


def test_telemetry_routing_quarantines_missing_required_fields(spark):
    raw = kafka_raw_df(
        spark,
        [
            _telemetry_payload(dasher_id=None),
            _telemetry_payload(zone_id=None),
        ],
        topic="dasher_telemetry",
    )

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert valid_df.collect() == []
    assert sorted(row["failure_reason"] for row in quarantine_df.collect()) == [
        "dasher id is required",
        "zone id is required",
    ]


def test_telemetry_routing_quarantines_out_of_contract_status(spark):
    raw = kafka_raw_df(
        spark, [_telemetry_payload(status="OFFLINE")], topic="dasher_telemetry"
    )

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert valid_df.collect() == []
    assert quarantine_df.collect()[0]["failure_reason"] == "status is invalid"


def test_telemetry_routing_quarantines_unparseable_timestamp(spark):
    """try_to_timestamp returns null under ANSI mode instead of killing the job."""
    raw = kafka_raw_df(
        spark,
        [_telemetry_payload(event_timestamp="not-a-timestamp")],
        topic="dasher_telemetry",
    )

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert valid_df.collect() == []
    assert quarantine_df.collect()[0]["failure_reason"] == "event timestamp is required"


def test_telemetry_routing_splits_a_mixed_batch(spark):
    raw = kafka_raw_df(
        spark,
        [
            _telemetry_payload(event_id="t_ok"),
            '{"event_id": "t_bad", "dash',
            _telemetry_payload(event_id="t_offline", status="OFFLINE"),
        ],
        topic="dasher_telemetry",
    )

    valid_df, quarantine_df = parse_and_route_dasher_telemetry(raw)

    assert [row["event_id"] for row in valid_df.collect()] == ["t_ok"]
    assert sorted(row["failure_reason"] for row in quarantine_df.collect()) == [
        "MALFORMED_JSON",
        "status is invalid",
    ]
