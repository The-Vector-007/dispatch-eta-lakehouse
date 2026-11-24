from pyspark.sql import DataFrame
from engines.spark.session import get_spark_session
from engines.spark.transforms.quarantine import parse_and_route_orders, parse_and_route_dasher_telemetry

def write_orders_batch(batch_df: DataFrame, batch_id: int):
    
    if batch_df.isEmpty():
        return
    #caching the batch to prevent spark to re-read from kafka
    batch_df.persist()

    try:
        valid_df, quarantine_df = parse_and_route_orders(batch_df)
        valid_df.write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/bronze/order_events")
        quarantine_df.write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/bronze/orders_quarantine")
    finally:
        batch_df.unpersist()
        
def write_telemetry_batch(batch_df: DataFrame, batch_id: int):
    
    if batch_df.isEmpty():
            return
    
    batch_df.persist()

    try:
        valid_df, quarantine_df = parse_and_route_dasher_telemetry(batch_df)
        valid_df.write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/bronze/dasher_telemetry")
        quarantine_df.write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/bronze/dasher_quarantine")
    finally:
        batch_df.unpersist()

if __name__ == "__main__":
    spark = get_spark_session("bronze-layer-ingestion")

    order_lifecycle_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:19092")
        .option("subscribe", "order_lifecycle_events")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    dasher_telemetry_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:19092")
        .option("subscribe", "dasher_telemetry")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    
    orders_query = (
        order_lifecycle_df.writeStream
        .foreachBatch(write_orders_batch)
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/bronze/orders")
        .trigger(availableNow=True)
        .start()
    )

    telemetry_query = (
        dasher_telemetry_df.writeStream
        .foreachBatch(write_telemetry_batch)
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/bronze/dasher_telemetry")
        .trigger(availableNow=True)
        .start()
    )

    orders_query.awaitTermination()
    telemetry_query.awaitTermination()
    spark.stop()