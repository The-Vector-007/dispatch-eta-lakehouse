from engines.spark.session import get_spark_session
from engines.spark.transforms.gold import (
    build_order_fulfillment,
    build_zone_daily_kpis,
    build_menu_item_performance,
    build_dasher_eta_features
)

SILVER_BASE = "s3a://lakehouse/silver"
GOLD_BASE = "s3a://lakehouse/gold"


def run_gold_job():
    spark = get_spark_session("gold-layer-aggregations")

    order_events_df = spark.read.format("delta").load(f"{SILVER_BASE}/fact_order_events")
    merchants_df = spark.read.format("delta").load(f"{SILVER_BASE}/dim_merchants")
    dashers_df = spark.read.format("delta").load(f"{SILVER_BASE}/dim_dashers")
    order_items_df = spark.read.format("delta").load(f"{SILVER_BASE}/fact_order_items")
    menu_items_df = spark.read.format("delta").load(f"{SILVER_BASE}/dim_menu_items")
    telemetry_df = spark.read.format("delta").load(f"{SILVER_BASE}/fact_dasher_telemetry")

    fulfillment_df = build_order_fulfillment(
        order_events_df, merchants_df, dashers_df
    ).persist()

    try:
        (
            fulfillment_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(f"{GOLD_BASE}/order_fulfillment")
        )

        zone_kpis_df = build_zone_daily_kpis(fulfillment_df)
        (
            zone_kpis_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(f"{GOLD_BASE}/zone_daily_kpis")
        )
        
        menu_perf_df = build_menu_item_performance(
            order_items_df, fulfillment_df, menu_items_df, merchants_df
        )
        (
            menu_perf_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(f"{GOLD_BASE}/menu_item_performance")
        )
        
        dasher_eta_features_df = build_dasher_eta_features(
            fulfillment_df,
            telemetry_df
        )
        (
            dasher_eta_features_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(f"{GOLD_BASE}/dasher_eta_features")
        )
    finally:
        fulfillment_df.unpersist()

    spark.stop()


if __name__ == "__main__":
    run_gold_job()