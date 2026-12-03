"""Schemas, row builders and the streaming harness shared by the Phase 5 tests.

Kept out of conftest.py on purpose: importing conftest by name makes pytest load it twice
(once as `conftest`, once as `tests.conftest`) and duplicate every fixture in it.
"""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from typing import Any, Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from engines.spark.schemas import order_item_schema

UTC = dt.timezone.utc

# Fixed so hour/day_of_week assertions do not depend on when the suite runs.
BASE_TS = dt.datetime(2026, 12, 3, 12, 0, 0, tzinfo=UTC)


def ts(**delta: float) -> dt.datetime:
    """BASE_TS shifted by a timedelta, e.g. `ts(minutes=-15)`."""
    return BASE_TS + dt.timedelta(**delta)


def naive(moment: dt.datetime) -> dt.datetime:
    """The form a collected Spark TimestampType comes back as.

    PySpark hands back datetimes with no tzinfo, already converted to
    spark.sql.session.timeZone (UTC here), so a tz-aware expected value never compares
    equal. Use this on the expected side of any timestamp assertion.
    """
    return moment.astimezone(UTC).replace(tzinfo=None)


# --- Schemas -------------------------------------------------------------------------
# Explicit rather than inferred, so event_timestamp is a real TimestampType and
# total_amount a DecimalType(10,2) exactly as the silver tables hold them.

ORDER_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("order_id", StringType()),
        StructField("consumer_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("dasher_id", StringType()),
        StructField("zone_id", StringType()),
        StructField("status", StringType()),
        # fact_order_events drops `items`; it is kept here because extract_order_items runs
        # on the pre-drop batch (jobs/silver_facts.py:13-17).
        StructField("items", ArrayType(order_item_schema)),
        StructField("total_amount", DecimalType(10, 2)),
        StructField("event_timestamp", TimestampType()),
    ]
)

TELEMETRY_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("dasher_id", StringType()),
        StructField("zone_id", StringType()),
        StructField("status", StringType()),
        StructField("event_timestamp", TimestampType()),
    ]
)

MERCHANT_DIM_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType()),
        StructField("name", StringType()),
        StructField("cuisine_type", StringType()),
        StructField("zone_id", StringType()),
        StructField("prep_time_baseline_mins", IntegerType()),
    ]
)

DASHER_DIM_SCHEMA = StructType(
    [
        StructField("dasher_id", StringType()),
        StructField("name", StringType()),
        StructField("zone_id", StringType()),
        StructField("vehicle_type", StringType()),
    ]
)

# What spark.readStream.format("kafka") hands the quarantine transforms.
KAFKA_RAW_SCHEMA = StructType(
    [
        StructField("value", StringType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("timestamp", TimestampType()),
    ]
)


# --- Row builders --------------------------------------------------------------------


def order_event(
    order_id: str,
    status: str,
    event_timestamp: dt.datetime,
    *,
    event_id: str | None = None,
    consumer_id: str = "c_001",
    merchant_id: str = "m_001",
    dasher_id: str = "d_001",
    zone_id: str = "zone_001",
    items: list[dict[str, Any]] | None = None,
    total_amount: str = "35.00",
) -> tuple:
    """One row shaped like silver.fact_order_events (plus `items`)."""
    return (
        event_id or f"e_{order_id}_{status}",
        order_id,
        consumer_id,
        merchant_id,
        dasher_id,
        zone_id,
        str(status),
        items,
        Decimal(total_amount),
        event_timestamp,
    )


def order_lifecycle(
    order_id: str,
    *,
    placed: dt.datetime | None = None,
    confirmed: dt.datetime | None = None,
    picked_up: dt.datetime | None = None,
    delivered: dt.datetime | None = None,
    cancelled: dt.datetime | None = None,
    **kw: Any,
) -> list[tuple]:
    """Emit one event row per milestone supplied, skipping the Nones."""
    milestones = (
        ("ORDER_PLACED", placed),
        ("MERCHANT_CONFIRMED", confirmed),
        ("FOOD_PICKED_UP", picked_up),
        ("DELIVERED", delivered),
        ("CANCELLED", cancelled),
    )
    return [
        order_event(order_id, status, when, **kw)
        for status, when in milestones
        if when is not None
    ]


def item(
    item_id: str = "mi_001",
    name: str = "Paneer Tikka",
    quantity: int = 2,
    unit_price: str = "14.00",
) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "name": name,
        "quantity": quantity,
        "unit_price": Decimal(unit_price),
    }


def telemetry_ping(
    dasher_id: str,
    zone_id: str,
    status: str,
    event_timestamp: dt.datetime,
    *,
    event_id: str | None = None,
) -> tuple:
    return (
        event_id or f"t_{dasher_id}_{event_timestamp.isoformat()}",
        dasher_id,
        zone_id,
        status,
        event_timestamp,
    )


def debezium_value(
    after: dict[str, Any] | None,
    *,
    ts_ms: int,
    op: str = "c",
    before: dict[str, Any] | None = None,
) -> str:
    """A Debezium envelope as the raw Kafka `value` string.

    parse_debezium_cdc reads from_json(col("value").cast("string"), envelope), so the tests
    must hand it JSON text rather than a struct.
    """
    return json.dumps({"before": before, "after": after, "op": op, "ts_ms": ts_ms})


def menu_item_after(
    *,
    item_id: str = "mi_001",
    merchant_id: str = "m_001",
    name: str = "Paneer Tikka Masala",
    price: float = 14.00,
    is_available: bool = True,
    created_at: str = "2026-12-01T00:00:00Z",
    updated_at: str = "2026-12-01T00:00:00Z",
) -> dict[str, Any]:
    """An `after` payload matching engines.spark.schemas.menu_item_cdc_schema."""
    return {
        "item_id": item_id,
        "merchant_id": merchant_id,
        "name": name,
        "price": price,
        "is_available": is_available,
        "created_at": created_at,
        "updated_at": updated_at,
    }


def kafka_raw_df(
    spark: SparkSession,
    values: list[str],
    *,
    topic: str = "marketplace.public.menu_items",
) -> DataFrame:
    """Wrap raw JSON strings in the column shape a Kafka source produces."""
    rows = [
        (value, topic, 0, offset, BASE_TS + dt.timedelta(seconds=offset))
        for offset, value in enumerate(values)
    ]
    return spark.createDataFrame(rows, KAFKA_RAW_SCHEMA)


# --- Streaming harness ---------------------------------------------------------------


def run_oneshot_stream(
    spark: SparkSession,
    rows: list[dict[str, Any]],
    schema: StructType,
    transform: Callable[[DataFrame], DataFrame],
    tmp_path,
    name: str,
) -> list:
    """Run `transform` over `rows` as a one-shot file-source stream and collect the result.

    deduplicate_order_events and deduplicate_telemetry_events call
    dropDuplicatesWithinWatermark, which Spark rejects on a static DataFrame, so they can
    only be exercised through a real streaming query. Every row goes into a *single* JSON
    file so the whole input arrives in one micro-batch -- that keeps the watermark, and so
    the result, deterministic.
    """
    src = tmp_path / f"{name}_src"
    src.mkdir(parents=True, exist_ok=True)
    (src / "batch.json").write_text(
        "\n".join(json.dumps(row) for row in rows), encoding="utf-8"
    )

    stream = spark.readStream.schema(schema).json(str(src))
    query = (
        transform(stream)
        .writeStream.format("memory")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / f"{name}_ckpt"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        if not query.awaitTermination(timeout=180):
            raise AssertionError(f"streaming query {name!r} did not finish in 180s")
        return spark.sql(f"SELECT * FROM {name}").collect()
    finally:
        if query.isActive:
            query.stop()
        spark.catalog.dropTempView(name)
