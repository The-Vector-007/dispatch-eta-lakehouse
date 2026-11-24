from engines.spark.session import get_spark_session
from engines.spark.transforms.quarantine import parse_and_route_orders

spark = get_spark_session("test-quarantine")

# Batch read all current messages from Kafka
raw_df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:19092")
    .option("subscribe", "order_lifecycle_events")
    .option("startingOffsets", "earliest")
    .load()
)

raw_df.printSchema()

valid_df, quarantine_df = parse_and_route_orders(raw_df)

valid_df.select("items").printSchema()

# print(f"Total: {raw_df.count()} | Valid: {valid_df.count()} | Quarantined: {quarantine_df.count()}")

# print("\n--- SAMPLE VALID ROWS ---")
# valid_df.show(5, truncate=False)

# print("\n--- SAMPLE QUARANTINED ROWS ---")
# quarantine_df.select("offset", "failure_reason", "raw_payload").show(5, truncate=False)

spark.stop()