from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    first,
    lit,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    sum as spark_sum,
    to_date,
    unix_timestamp,
    when,
    coalesce,
    countDistinct
)
from engines.spark.transforms.silver_facts import Status


def build_order_fulfillment(
    order_events_df: DataFrame,
    merchants_df: DataFrame,
    dashers_df: DataFrame,
) -> DataFrame:
    pivoted = order_events_df.groupBy("order_id").agg(
        first("consumer_id", ignorenulls=True).alias("consumer_id"),
        first("merchant_id", ignorenulls=True).alias("merchant_id"),
        first("dasher_id", ignorenulls=True).alias("dasher_id"),
        first("zone_id", ignorenulls=True).alias("zone_id"),
        spark_max("total_amount").alias("total_amount"),
        spark_min(when(col("status") == Status.ORDER_PLACED, col("event_timestamp"))).alias("placed_at"),
        spark_min(when(col("status") == Status.MERCHANT_CONFIRMED, col("event_timestamp"))).alias("confirmed_at"),
        spark_min(when(col("status") == Status.FOOD_PICKED_UP, col("event_timestamp"))).alias("picked_up_at"),
        spark_min(when(col("status") == Status.DELIVERED, col("event_timestamp"))).alias("delivered_at"),
        spark_min(when(col("status") == Status.CANCELLED, col("event_timestamp"))).alias("cancelled_at"),
    )

    with_status = pivoted.withColumn(
        "final_status",
        when(col("delivered_at").isNotNull(), lit(Status.DELIVERED))
        .when(col("cancelled_at").isNotNull(), lit(Status.CANCELLED))
        .otherwise(Status.IN_PROGRESS),
    ).withColumn(
        "order_date", 
        to_date(coalesce(
            col("placed_at"), 
            col("confirmed_at"), 
            col("picked_up_at"), 
            col("delivered_at"), 
            col("cancelled_at")
        ))
    )

    with_durations = (
        with_status
        .withColumn(
            "prep_duration_mins",
            spark_round((unix_timestamp("picked_up_at") - unix_timestamp("confirmed_at")) / 60.0, 2),
        )
        .withColumn(
            "delivery_duration_mins",
            spark_round((unix_timestamp("delivered_at") - unix_timestamp("picked_up_at")) / 60.0, 2),
        )
        .withColumn(
            "total_fulfillment_mins",
            spark_round((unix_timestamp("delivered_at") - unix_timestamp("placed_at")) / 60.0, 2),
        )
    )

    merchants_slim = merchants_df.select(
        col("merchant_id"),
        col("name").alias("merchant_name"),
        col("cuisine_type"),
        col("prep_time_baseline_mins"),
    )

    dashers_slim = dashers_df.select(
        col("dasher_id"),
        col("vehicle_type"),
    )

    return (
        with_durations
        .join(merchants_slim, on="merchant_id", how="left")
        .join(dashers_slim, on="dasher_id", how="left")
        .withColumn(
            "prep_variance_mins",
            spark_round(col("prep_duration_mins") - col("prep_time_baseline_mins"), 2),
        )
    )


def build_zone_daily_kpis(fulfillment_df: DataFrame) -> DataFrame:
    return (
        fulfillment_df.groupBy("zone_id", "order_date")
        .agg(
            count("order_id").alias("total_orders"),
            spark_sum(when(col("final_status") == Status.DELIVERED, 1).otherwise(0)).alias("delivered_orders"),
            spark_sum(when(col("final_status") == Status.CANCELLED, 1).otherwise(0)).alias("cancelled_orders"),
            spark_sum(when(col("final_status") == Status.IN_PROGRESS, 1).otherwise(0)).alias("in_progress_orders"),
            spark_round(
                spark_sum(when(col("final_status") != Status.CANCELLED, col("total_amount")).otherwise(0)),
                2,
            ).alias("gross_merchandise_value"),
            spark_round(avg("prep_duration_mins"), 2).alias("avg_prep_mins"),
            spark_round(avg("delivery_duration_mins"), 2).alias("avg_delivery_mins"),
            spark_round(avg("total_fulfillment_mins"), 2).alias("avg_total_fulfillment_mins"),
        )
        .withColumn(
            "cancellation_rate",
            spark_round(col("cancelled_orders") / col("total_orders"), 4),
        )
    )

def build_menu_item_performance(
    order_items_df: DataFrame,
    fulfillment_df: DataFrame,
    menu_items_df: DataFrame,
    merchants_df: DataFrame,
) -> DataFrame:
    fulfillment_slim = fulfillment_df.select(
        col("order_id"),
        col("final_status"),
        col("order_date"),
    )

    menu_slim = menu_items_df.select(
        col("item_id").alias("dim_item_id"),
        col("name").alias("catalog_item_name"),
        col("price").alias("catalog_price"),
        col("effective_from"),
        col("effective_to"),
    )

    merchants_slim = merchants_df.select(
        col("merchant_id"),
        col("name").alias("merchant_name"),
        col("cuisine_type"),
    )

    joined = (
        order_items_df.alias("oi")
        .join(fulfillment_slim, on="order_id", how="left")
        #matchind historical data correctly
        .join(
            menu_slim,
            on=(
                (col("oi.item_id") == col("dim_item_id"))
                & (col("oi.event_timestamp") >= col("effective_from"))
                & (
                    (col("oi.event_timestamp") < col("effective_to"))
                    | col("effective_to").isNull()
                )
            ),
            how="left",
        )
        .join(merchants_slim, on="merchant_id", how="left")
        .withColumn("effective_status", coalesce(col("final_status"), lit(Status.IN_PROGRESS)))
        .withColumn("item_name", coalesce(col("catalog_item_name"), col("oi.name")))
    )

    not_cancelled = col("effective_status") != Status.CANCELLED

    return (
        joined.groupBy("order_date", "item_id", "merchant_id", "merchant_name", "cuisine_type")
        .agg(
            first("item_name", ignorenulls=True).alias("item_name"),
            countDistinct(when(not_cancelled, col("order_id"))).alias("total_orders"),
            spark_sum(when(not_cancelled, col("quantity")).otherwise(0)).alias("units_sold"),
            spark_sum(when(col("effective_status") == Status.CANCELLED, col("quantity")).otherwise(0)).alias("cancelled_units"),
            spark_round(
                spark_sum(when(not_cancelled, col("quantity") * col("catalog_price")).otherwise(lit(0.0))),
                2,
            ).alias("gross_item_revenue"),
        )
        .withColumn(
            "avg_selling_price",
            when(
                col("units_sold") > 0,
                spark_round(col("gross_item_revenue") / col("units_sold"), 2),
            ),
        )
    )