from enum import StrEnum
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode

class Status(StrEnum):
    ORDER_PLACED = "ORDER_PLACED"
    MERCHANT_CONFIRMED = "MERCHANT_CONFIRMED"
    DASHER_ASSIGNED = "DASHER_ASSIGNED"
    FOOD_PICKED_UP = "FOOD_PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"
    IN_PROGRESS = "IN_PROGRESS"


def deduplicate_order_events(df: DataFrame) -> DataFrame:
    df = df.withWatermark("event_timestamp", "10 minutes") \
        .dropDuplicatesWithinWatermark(["event_id"])
    return df

def extract_order_items(df: DataFrame) -> DataFrame:
    df = df \
        .filter(col("status") == Status.ORDER_PLACED)
    
    exploded_df = df \
                .withColumn(
                    "item",
                    explode(col("items"))
                )
    result_df = exploded_df \
                .select(
                    col("event_id"),
                    col("order_id"),
                    col("merchant_id"),
                    col("event_timestamp"),
                    col("item.item_id"),
                    col("item.name"),
                    col("item.quantity"),
                    col("item.unit_price"),
                    (col("item.quantity") * col("item.unit_price")).alias("line_total")
                )
    return result_df

def deduplicate_telemetry_events(df: DataFrame) -> DataFrame:
    df = df.withWatermark("event_timestamp", "10 minutes") \
        .dropDuplicatesWithinWatermark(["event_id"])
    return df