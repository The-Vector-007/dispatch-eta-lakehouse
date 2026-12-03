from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    col,
    collect_set,
    count,
    explode,
    round as spark_round,
    row_number,
    size,
    struct,
    sum as spark_sum,
    unix_timestamp,
    when,
    window,
)
from engines.spark.transforms.silver_facts import Status

WINDOW_DURATION = "15 minutes"
SLIDE_DURATION = "1 minute"
WATERMARK_DELAY = "2 minutes"

#transforming the incoming telemetry stream into feature specifc stream
def build_dasher_activity_stream(telemetry_df: DataFrame) -> DataFrame:
    """Count pings and ON_DELIVERY pings per dasher in 15m sliding windows."""
    return (
        telemetry_df.filter(
            col("dasher_id").isNotNull() & col("timestamp").isNotNull()
        )
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            window(col("event_timestamp"), WINDOW_DURATION, SLIDE_DURATION).alias("win"),
            col("dasher_id")
        )
        .agg(
            count("event_id").alias("dasher_pings_15m"), #total pings
            spark_sum(when(col("status") == "ON_DELIVERY", 1).otherwise(0)).alias("busy_pings")
        )
        .select(
            col("win.end").alias("window_end"),
            col("dasher_id"),
            col("dasher_pings_15m"),
            col("busy_pings"),
        )
    )

def finalize_dasher_activity_batch(windowed_df: DataFrame) -> DataFrame:
    """Inside foreachBatch, keep only the newest 15m window per dasher."""
    latest_per_dasher = Window.partitionBy("dasher_id").orderBy(col("window_end").desc())
    
    return(
        windowed_df.withColumn("rn", row_number().over(latest_per_dasher))
        .filter(col("rn") == 1)
        .withColumn(
            "dasher_busy_ping_ratio_15m",
            when(
                col("dasher_pings_15m") > 0,
                spark_round(
                    col("busy_pings") / col("dasher_pings_15m"), 4 
                )
            ),
        )
        .select(
            "dasher_id",
            "dasher_pings_15m",
            "dasher_busy_ping_ratio_15m",
            unix_timestamp(col("window_end")).alias("updated_at"),
        )
    )

def build_zone_demand_stream(order_events_df: DataFrame) -> DataFrame:
    """Count distinct placed orders per zone in 15m sliding windows."""
    return(
        order_events_df.filter(
            (col("status") == Status.ORDER_PLACED)
            & col("zone_id").isNotNull()
            & col("order_id").isNotNull()
            & col("event_timestamp").isNotNull()
        )
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            window(col("event_timestamp"), WINDOW_DURATION, SLIDE_DURATION).alias("win"),
            col("zone_id")
        )
        # Spark Structured Streaming forbids exact countDistinct(); collect_set keeps
        # exact counts at local scale (swap to approx_count_distinct at high throughput).
        .agg(size(collect_set("order_id")).alias("zone_recent_orders_15m"))
        .select(
            col("win.end").alias("window_end"),
            col("zone_id"),
            col("zone_recent_orders_15m")
        )
    )

def finalize_zone_demand_batch(windowed_df: DataFrame) -> DataFrame:
    """Inside foreachBatch, keep only the newest 15m demand window per zone."""
    latest_per_zone = Window.partitionBy("zone_id").orderBy(col("window_end").desc())
    
    return (
        windowed_df.withColumn("rn", row_number().over(latest_per_zone))
        .filter(col("rn") == 1)
        .select(
            "zone_id",
            "zone_recent_orders_15m",
            unix_timestamp(col("window_end")).alias("updated_at"),
        )
    )

def build_zone_supply_stream(telemetry_df: DataFrame) -> DataFrame:
    """Collect pings per (window, zone_id) so update mode retains all active dashers."""
    return (
        telemetry_df.filter(
            col("zone_id").isNotNull()
            & col("dasher_id").isNotNull()
            & col("event_timestamp").isNotNull()
        )
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            window(col("event_timestamp"), WINDOW_DURATION, SLIDE_DURATION).alias("win"),
            col("zone_id"),
        )
        # Grouping at zone_id grain retains every active dasher in the 15m window
        # inside Spark state (at high throughput, replace with transformWithState).
        .agg(
            collect_set(
                struct(col("event_timestamp"), col("dasher_id"), col("status"))
            ).alias("pings")
        )
        .select(
            col("win.end").alias("window_end"),
            col("zone_id"),
            col("pings"),
        )
    )


def finalize_zone_supply_batch(windowed_df: DataFrame) -> DataFrame:
    """Keep the newest 15m window per zone, then resolve each dasher's latest status."""
    latest_per_zone = Window.partitionBy("zone_id").orderBy(col("window_end").desc())
    latest_per_dasher = Window.partitionBy("zone_id", "dasher_id").orderBy(
        col("event_timestamp").desc()
    )

    return (
        windowed_df.withColumn("zone_rn", row_number().over(latest_per_zone))
        .filter(col("zone_rn") == 1)
        .select(
            col("zone_id"),
            col("window_end"),
            explode(col("pings")).alias("ping"),
        )
        .select(
            col("zone_id"),
            col("window_end"),
            col("ping.event_timestamp").alias("event_timestamp"),
            col("ping.dasher_id").alias("dasher_id"),
            col("ping.status").alias("status"),
        )
        .withColumn("dasher_rn", row_number().over(latest_per_dasher))
        .filter(col("dasher_rn") == 1)
        .groupBy("zone_id", "window_end")
        .agg(
            count("dasher_id").alias("zone_active_dashers_15m"),
            spark_sum(when(col("status") == "AVAILABLE", 1).otherwise(0)).alias(
                "zone_available_dashers_15m"
            ),
            spark_sum(when(col("status") == "ON_DELIVERY", 1).otherwise(0)).alias(
                "zone_busy_dashers_15m"
            ),
        )
        .withColumn(
            "zone_utilization_rate_15m",
            when(
                col("zone_active_dashers_15m") > 0,
                spark_round(
                    col("zone_busy_dashers_15m") / col("zone_active_dashers_15m"), 4
                ),
            ),
        )
        .select(
            "zone_id",
            "zone_active_dashers_15m",
            "zone_available_dashers_15m",
            "zone_busy_dashers_15m",
            "zone_utilization_rate_15m",
            unix_timestamp(col("window_end")).alias("updated_at"),
        )
    )