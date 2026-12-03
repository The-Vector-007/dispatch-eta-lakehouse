from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    countDistinct,
    dayofweek,
    expr,
    first,
    hour,
    lit,
    min as spark_min,
    max as spark_max,
    round as spark_round,
    row_number,
    sum as spark_sum,
    to_date,
    when,
    unix_timestamp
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
            # Guard the averages: build_order_fulfillment computes durations by plain
            # subtraction, so an order with inverted timestamps (delivered before picked up)
            # carries a negative duration. Cancelled orders are already safe -- their
            # duration is NULL and avg skips NULLs -- but a negative is a real number and
            # would drag the mean down silently.
            spark_round(
                avg(when(col("prep_duration_mins") >= 0, col("prep_duration_mins"))), 2
            ).alias("avg_prep_mins"),
            spark_round(
                avg(when(col("delivery_duration_mins") >= 0, col("delivery_duration_mins"))), 2
            ).alias("avg_delivery_mins"),
            spark_round(
                avg(when(col("total_fulfillment_mins") >= 0, col("total_fulfillment_mins"))), 2
            ).alias("avg_total_fulfillment_mins"),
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

def build_dasher_eta_features(
    fulfillment_df: DataFrame,
    telemetry_df: DataFrame,
) -> DataFrame:
    """Point-in-time features for the ETA model, every window anchored on picked_up_at.

    Why pickup and not placement: the target is delivery_duration_mins, which is
    delivered_at - picked_up_at, so the prediction is made at pickup and everything up to
    picked_up_at is legitimately knowable. Anchoring some features on placed_at instead
    created train/serve skew, because ml/predict_eta.py reads the zone and dasher hashes
    from Redis together at prediction time and derives hour/day_of_week from "now".
    Keep placed_at in the output: ml/train_eta.py sorts on it for the chronological split.
    """
    base_orders = (
        fulfillment_df.filter(
            (col("final_status") == Status.DELIVERED)
            & col("placed_at").isNotNull()
            & col("picked_up_at").isNotNull()
            & (col("prep_duration_mins") >= 0)
            & (col("delivery_duration_mins") >= 0)
            & (col("total_fulfillment_mins") >= 0)
        )
        .select(
            "order_id",
            "dasher_id",
            "merchant_id",
            "zone_id",
            "order_date",
            "placed_at",
            "picked_up_at",
            "vehicle_type",
            "cuisine_type",
            "prep_time_baseline_mins",
            "total_amount",
            "delivery_duration_mins",
            "total_fulfillment_mins",
            hour("picked_up_at").alias("hour"),
            dayofweek("picked_up_at").alias("day_of_week"),
        )
    )

    # 1. Point-in-time zone supply (latest status per dasher in
    #    [picked_up_at - 15m, picked_up_at])
    supply_window = Window.partitionBy("o.order_id", "t.dasher_id").orderBy(
        col("t.event_timestamp").desc()
    )
    ranked_supply = (
        base_orders.alias("o")
        .join(
            telemetry_df.alias("t"),
            on=(
                (col("o.zone_id") == col("t.zone_id"))
                & (col("t.event_timestamp") <= col("o.picked_up_at"))
                & (
                    col("t.event_timestamp")
                    >= col("o.picked_up_at") - expr("INTERVAL 15 MINUTES")
                )
            ),
            how="left",
        )
        .select(
            col("o.order_id").alias("order_id"),
            col("t.dasher_id").alias("telemetry_dasher_id"),
            col("t.status").alias("telemetry_status"),
            row_number().over(supply_window).alias("rn"),
        )
    )

    zone_supply = (
        ranked_supply.filter(col("rn") == 1)
        .groupBy("order_id")
        .agg(
            countDistinct("telemetry_dasher_id").alias("zone_active_dashers_15m"),
            spark_sum(when(col("telemetry_status") == "AVAILABLE", 1).otherwise(0)).alias(
                "zone_available_dashers_15m"
            ),
            spark_sum(when(col("telemetry_status") == "ON_DELIVERY", 1).otherwise(0)).alias(
                "zone_busy_dashers_15m"
            ),
        )
        .withColumn(
            "zone_utilization_rate_15m",
            when(
                col("zone_active_dashers_15m") > 0,
                spark_round(col("zone_busy_dashers_15m") / col("zone_active_dashers_15m"), 4),
            ),
        )
    )

    # 2. Point-in-time zone demand (competing orders placed in
    #    [picked_up_at - 15m, picked_up_at]). The predicate still reads the *other* order's
    #    placement time; only the anchor moved. Self-exclusion is now load-bearing: with a
    #    pickup anchor an order's own placed_at usually falls inside its own window.
    all_orders_slim = fulfillment_df.select(
        col("order_id").alias("other_order_id"),
        col("zone_id").alias("other_zone_id"),
        col("placed_at").alias("other_placed_at"),
    ).filter(col("other_placed_at").isNotNull())

    zone_demand = (
        base_orders.alias("o")
        .join(
            all_orders_slim,
            on=(
                (col("o.zone_id") == col("other_zone_id"))
                & (col("o.order_id") != col("other_order_id"))
                & (col("other_placed_at") <= col("o.picked_up_at"))
                & (
                    col("other_placed_at")
                    >= col("o.picked_up_at") - expr("INTERVAL 15 MINUTES")
                )
            ),
            how="left",
        )
        .groupBy(col("o.order_id").alias("order_id"))
        .agg(count("other_order_id").alias("zone_recent_orders_15m"))
    )

    # 3. Assigned dasher activity in [picked_up_at - 15m, picked_up_at]
    dasher_activity = (
        base_orders.alias("o")
        .join(
            telemetry_df.alias("t"),
            on=(
                (col("o.dasher_id") == col("t.dasher_id"))
                & (col("t.event_timestamp") <= col("o.picked_up_at"))
                & (col("t.event_timestamp") >= col("o.picked_up_at") - expr("INTERVAL 15 MINUTES"))
            ),
            how="left",
        )
        .groupBy(col("o.order_id").alias("order_id"))
        .agg(
            count("t.event_id").alias("dasher_pings_15m"),
            spark_sum(when(col("t.status") == "ON_DELIVERY", 1).otherwise(0)).alias("busy_pings"),
        )
        .withColumn(
            "dasher_busy_ping_ratio_15m",
            when(
                col("dasher_pings_15m") > 0,
                spark_round(col("busy_pings") / col("dasher_pings_15m"), 4),
            ),
        )
        .drop("busy_pings")
    )

    # 4. Final feature assembly
    return (
        base_orders.join(zone_supply, on="order_id", how="left")
        .join(zone_demand, on="order_id", how="left")
        .join(dasher_activity, on="order_id", how="left")
        .withColumn("zone_active_dashers_15m", coalesce(col("zone_active_dashers_15m"), lit(0)))
        .withColumn("zone_available_dashers_15m", coalesce(col("zone_available_dashers_15m"), lit(0)))
        .withColumn("zone_busy_dashers_15m", coalesce(col("zone_busy_dashers_15m"), lit(0)))
        .withColumn("zone_recent_orders_15m", coalesce(col("zone_recent_orders_15m"), lit(0)))
        .withColumn("dasher_pings_15m", coalesce(col("dasher_pings_15m"), lit(0)))
        .withColumn(
            "zone_demand_supply_ratio",
            when(
                col("zone_available_dashers_15m") > 0,
                spark_round(col("zone_recent_orders_15m") / col("zone_available_dashers_15m"), 4),
            ),
        )
    )