from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit
from delta import DeltaTable
from engines.spark.session import get_spark_session
from engines.spark.transforms.scd2 import parse_debezium_cdc, latest_per_key
from engines.spark.schemas import menu_item_cdc_schema, merchant_cdc_schema, dasher_cdc_schema, consumer_cdc_schema

DIM_MENU_ITEMS_PATH = "s3a://lakehouse/silver/dim_menu_items"

def write_menu_items_batch(batch_df: DataFrame, batch_id: int):
    
    if batch_df.isEmpty():
        return
    
    spark = batch_df.sparkSession
    
    staged_df = parse_debezium_cdc(batch_df, menu_item_cdc_schema)
    if staged_df.isEmpty():
        return
    
    staged_df = latest_per_key(staged_df, "item_id").persist()
    
    try:
        
        #First run -> table doesn't exist
        if not DeltaTable.isDeltaTable(spark, DIM_MENU_ITEMS_PATH):
            (
                staged_df
                .withColumn("effective_from", col("cdc_timestamp"))
                .withColumn("effective_to", lit(None).cast("timestamp"))
                .withColumn("is_current", lit(True))
                .write.format("delta")
                .mode("overwrite")
                .save(DIM_MENU_ITEMS_PATH)
            )
            return

        #SCD Type 2 MERGE - on subsequent runs
        target = DeltaTable.forPath(spark, DIM_MENU_ITEMS_PATH)
        current_target = target.toDF().filter(col("is_current") == True)
        
        #Find rows that changed (based on price, name, availability)
        changed_rows = (
            staged_df.alias("s")
            .join(current_target.alias("t"), on="item_id", how="inner")
            .filter(
                (col("s.price") != col("t.price"))
                | (col("s.name") != col("t.name"))
                | (col("s.is_available") != col("t.is_available"))
            )
            .select("s.*")
        )
        
        # 1. Rows with merge_key = item_id -> match & expire old version
        # 2. Changed rows with merge_key = NULL -> force INSERT as new active version
        staged_updates = (
            staged_df.withColumn("merge_key", col("item_id"))
            .unionByName(changed_rows.withColumn("merge_key", lit(None).cast("string")))
        )
        
        (
            target.alias("t")
            .merge(
                staged_updates.alias("s"),
                "t.item_id = s.merge_key AND t.is_current = true"
            )
            .whenMatchedUpdate(
                condition="t.price != s.price OR t.name != s.name OR t.is_available != s.is_available",
                set = {
                    "is_current": lit(False),
                    "effective_to": col("s.cdc_timestamp")
                }
            )
            .whenNotMatchedInsert(
                values={
                    "item_id": col("s.item_id"),
                    "merchant_id": col("s.merchant_id"),
                    "name": col("s.name"),
                    "price": col("s.price"),
                    "is_available": col("s.is_available"),
                    "created_at": col("s.created_at"),
                    "updated_at": col("s.updated_at"),
                    "cdc_op": col("s.cdc_op"),
                    "cdc_timestamp": col("s.cdc_timestamp"),
                    "effective_from": col("s.cdc_timestamp"),
                    "effective_to": lit(None).cast("timestamp"),
                    "is_current": lit(True)
                }
            )
            .execute()
        )
    finally:
        staged_df.unpersist()
        

def make_scd1_writer(schema, key_col: str, target_path: str):
    def write_batch(batch_df: DataFrame, batch_id: int):
        if batch_df.isEmpty():
            return

        spark = batch_df.sparkSession
        staged_df = parse_debezium_cdc(batch_df, schema)
        if staged_df.isEmpty():
            return

        staged_df = latest_per_key(staged_df, key_col)

        if not DeltaTable.isDeltaTable(spark, target_path):
            staged_df.write.format("delta").mode("overwrite").save(target_path)
            return

        (
            DeltaTable.forPath(spark, target_path).alias("t")
            .merge(staged_df.alias("s"), f"t.{key_col} = s.{key_col}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    return write_batch
        

if __name__ == "__main__":
    spark = get_spark_session("silver-layer-dim-transformation")
    
    menu_items_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:19092")
        .option("subscribe", "marketplace.public.menu_items")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    
    menu_items_query = (
        menu_items_df.writeStream
        .foreachBatch(write_menu_items_batch)
        .option("checkpointLocation", DIM_MENU_ITEMS_PATH)
        .trigger(availableNow=True)
        .start()
    )
    
    scd1_configs = [
        ("marketplace.public.merchants", merchant_cdc_schema, "merchant_id", "dim_merchants"),
        ("marketplace.public.dashers", dasher_cdc_schema, "dasher_id", "dim_dashers"),
        ("marketplace.public.consumers", consumer_cdc_schema, "consumer_id", "dim_consumers"),
    ]
    
    queries = [menu_items_query]
    
    for topic, schema, key_col, table_name in scd1_configs:
        stream_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "localhost:19092")
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        q = (
            stream_df.writeStream
            .foreachBatch(make_scd1_writer(schema, key_col, f"s3a://lakehouse/silver/{table_name}"))
            .option("checkpointLocation", f"s3a://lakehouse/checkpoints/silver/{table_name}")
            .trigger(availableNow=True)
            .start()
        )
        queries.append(q)

    for q in queries:
        q.awaitTermination()

    spark.stop()
    
    