from pyspark.sql import DataFrame
from engines.spark.session import get_spark_session
from engines.spark.transforms.silver_facts import extract_order_items, deduplicate_order_events, deduplicate_telemetry_events

def write_order_facts_batch(batch_df: DataFrame, batch_id: int):
    
    if batch_df.isEmpty():
        return
    
    batch_df.persist()
    
    try:
        batch_df.drop("items").write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/silver/fact_order_events")
            
        items_df = extract_order_items(batch_df)
        
        if not items_df.isEmpty():
            items_df.write.format("delta") \
                    .mode("append") \
                    .save("s3a://lakehouse/silver/fact_order_items")
                
    finally:
        batch_df.unpersist()
        
def write_telemetry_batch(batch_df: DataFrame, batch_id: int):

    if batch_df.isEmpty():
        return
        
    batch_df.persist()
    
    try:
        batch_df.write.format("delta") \
            .mode("append") \
            .save("s3a://lakehouse/silver/fact_dasher_telemetry")
                
    finally:
        batch_df.unpersist()
        
if __name__ == "__main__":
    
    spark = get_spark_session("silver-layer-transformation")
    
    bronze_orders_df = (
        spark.readStream.format("delta") \
        .load("s3a://lakehouse/bronze/order_events")
    )
    
    bronze_telemetry_df = (
            spark.readStream.format("delta")
            .load("s3a://lakehouse/bronze/dasher_telemetry")
    )
    
    deduped_orders_df = deduplicate_order_events(bronze_orders_df)
    deduped_telemetry_df = deduplicate_telemetry_events(bronze_telemetry_df)
    
    orders_query = (
        deduped_orders_df.writeStream
        .foreachBatch(write_order_facts_batch)
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver/fact_orders")
        .trigger(availableNow=True)
        .start()
    )
    
    telemetry_query = (
        deduped_telemetry_df.writeStream
        .foreachBatch(write_telemetry_batch)
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver/fact_telemetry")
        .trigger(availableNow=True)
        .start()
    )
    
    orders_query.awaitTermination()
    telemetry_query.awaitTermination()
    spark.stop()
    
    