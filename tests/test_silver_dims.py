"""SCD Type 2 on dim_menu_items.

The logic under test is engines/spark/jobs/silver_dims.py::write_menu_items_batch, not a
transforms/ module -- there is no transforms/silver_dims.py. Two consequences shape every
test here:

  * it consumes *raw Kafka-shaped* rows. parse_debezium_cdc reads
    from_json(col("value").cast("string"), debezium_envelope_schema(menu_item_cdc_schema)),
    so the input is JSON text in a `value` column, not a struct.
  * it writes to the module constant DIM_MENU_ITEMS_PATH, which points at s3a://, so each
    test monkeypatches it to a local tmp_path.

The first call takes the `not DeltaTable.isDeltaTable(...)` branch and the rest take the
MERGE branch, so the tests drive it sequentially against one path.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from engines.spark.jobs import silver_dims
from tests.helpers import (
    KAFKA_RAW_SCHEMA,
    debezium_value,
    kafka_raw_df,
    menu_item_after,
)

# Debezium ts_ms values; ordered so cdc_timestamp ordering is unambiguous.
T0 = 1796000000000  # 2026-11-23 ~10:13 UTC
T1 = T0 + 600_000   # +10 minutes
T2 = T1 + 600_000   # +20 minutes


@pytest.fixture
def dim_path(tmp_path, monkeypatch):
    """Redirect the hardcoded s3a:// target at a local Delta table for this test."""
    target = tmp_path / "dim_menu_items"
    monkeypatch.setattr(silver_dims, "DIM_MENU_ITEMS_PATH", str(target))
    return str(target)


def _apply(spark, values, batch_id=0):
    silver_dims.write_menu_items_batch(kafka_raw_df(spark, values), batch_id)


def _read(spark, dim_path):
    return spark.read.format("delta").load(dim_path)


def _rows_by_price(spark, dim_path):
    return {row["price"]: row for row in _read(spark, dim_path).collect()}


# --- initial insert -----------------------------------------------------------------


def test_initial_insert_opens_a_current_version(spark, dim_path):
    _apply(spark, [debezium_value(menu_item_after(price=14.00), ts_ms=T0, op="c")])

    rows = _read(spark, dim_path).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row["item_id"] == "mi_001"
    assert row["price"] == Decimal("14.00")
    assert row["is_current"] is True
    assert row["effective_to"] is None, "an open-ended current version"
    assert row["effective_from"] == row["cdc_timestamp"]


def test_initial_insert_keeps_only_the_latest_cdc_row_per_key(spark, dim_path):
    """latest_per_key collapses two updates to the same item within one batch."""
    _apply(
        spark,
        [
            debezium_value(menu_item_after(price=14.00), ts_ms=T0, op="c"),
            debezium_value(menu_item_after(price=15.50), ts_ms=T1, op="u"),
        ],
    )

    rows = _read(spark, dim_path).collect()

    assert len(rows) == 1
    assert rows[0]["price"] == Decimal("15.50"), "the later ts_ms wins"


# --- attribute change -> close the old version, open a new one ----------------------


def test_price_change_closes_prior_version_and_opens_a_new_one(spark, dim_path):
    _apply(spark, [debezium_value(menu_item_after(price=14.00), ts_ms=T0, op="c")])
    _apply(
        spark,
        [debezium_value(menu_item_after(price=16.50), ts_ms=T1, op="u")],
        batch_id=1,
    )

    rows = _rows_by_price(spark, dim_path)

    assert set(rows) == {Decimal("14.00"), Decimal("16.50")}, "history is preserved"

    closed = rows[Decimal("14.00")]
    current = rows[Decimal("16.50")]

    assert closed["is_current"] is False
    assert closed["effective_to"] is not None
    assert closed["effective_to"] == current["effective_from"], "no gap between versions"

    assert current["is_current"] is True
    assert current["effective_to"] is None


def test_name_change_also_triggers_a_new_version(spark, dim_path):
    _apply(spark, [debezium_value(menu_item_after(name="Paneer Tikka"), ts_ms=T0)])
    _apply(
        spark,
        [debezium_value(menu_item_after(name="Paneer Tikka Masala"), ts_ms=T1, op="u")],
        batch_id=1,
    )

    rows = _read(spark, dim_path).collect()
    current = [row for row in rows if row["is_current"]]

    assert len(rows) == 2
    assert len(current) == 1
    assert current[0]["name"] == "Paneer Tikka Masala"


def test_availability_change_also_triggers_a_new_version(spark, dim_path):
    _apply(spark, [debezium_value(menu_item_after(is_available=True), ts_ms=T0)])
    _apply(
        spark,
        [debezium_value(menu_item_after(is_available=False), ts_ms=T1, op="u")],
        batch_id=1,
    )

    rows = _read(spark, dim_path).collect()
    current = [row for row in rows if row["is_current"]]

    assert len(rows) == 2
    assert current[0]["is_available"] is False


def test_exactly_one_current_version_survives_three_changes(spark, dim_path):
    for batch_id, (price, ts_ms) in enumerate(
        [(14.00, T0), (16.50, T1), (18.25, T2)]
    ):
        _apply(
            spark,
            [debezium_value(menu_item_after(price=price), ts_ms=ts_ms, op="u")],
            batch_id=batch_id,
        )

    rows = _read(spark, dim_path).collect()
    current = [row for row in rows if row["is_current"]]

    assert len(rows) == 3, "every version retained"
    assert len(current) == 1
    assert current[0]["price"] == Decimal("18.25")
    assert all(row["effective_to"] is not None for row in rows if not row["is_current"])


# --- unchanged re-emit --------------------------------------------------------------


def test_unchanged_record_does_not_create_a_duplicate_version(spark, dim_path):
    """Debezium re-emits on any UPDATE, including no-op ones; SCD2 must absorb that.

    The MERGE matches the current row, the whenMatchedUpdate condition is false because no
    tracked attribute differs, and whenNotMatchedInsert cannot fire on a matched row -- so
    neither branch touches the table.
    """
    payload = menu_item_after(price=14.00)
    _apply(spark, [debezium_value(payload, ts_ms=T0, op="c")])
    _apply(spark, [debezium_value(payload, ts_ms=T1, op="u")], batch_id=1)

    rows = _read(spark, dim_path).collect()

    assert len(rows) == 1, "a no-op update must not open a second version"
    assert rows[0]["is_current"] is True
    assert rows[0]["effective_to"] is None


def test_untracked_column_change_does_not_create_a_new_version(spark, dim_path):
    """Only price, name and is_available are tracked -- updated_at alone is not a change."""
    _apply(
        spark,
        [debezium_value(menu_item_after(updated_at="2026-12-01T00:00:00Z"), ts_ms=T0)],
    )
    _apply(
        spark,
        [
            debezium_value(
                menu_item_after(updated_at="2026-12-02T09:30:00Z"), ts_ms=T1, op="u"
            )
        ],
        batch_id=1,
    )

    assert _read(spark, dim_path).count() == 1


# --- guards -------------------------------------------------------------------------


def test_empty_batch_is_a_noop(spark, dim_path):
    """The isEmpty() guard returns before touching Delta, so no table is created."""
    empty = spark.createDataFrame([], KAFKA_RAW_SCHEMA)

    silver_dims.write_menu_items_batch(empty, 0)

    assert not (Path(dim_path) / "_delta_log").exists()


def test_tombstones_are_ignored(spark, dim_path):
    """parse_debezium_cdc filters cdc.after IS NULL, so a delete never reaches the table."""
    _apply(spark, [debezium_value(menu_item_after(), ts_ms=T0, op="c")])
    _apply(spark, [debezium_value(None, ts_ms=T1, op="d")], batch_id=1)

    rows = _read(spark, dim_path).collect()

    assert len(rows) == 1
    assert rows[0]["is_current"] is True, "the live version is untouched by the delete"
