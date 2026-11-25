from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, from_json, row_number
from pyspark.sql.types import StructType
from engines.spark.schemas import debezium_envelope_schema

def parse_debezium_cdc(raw_df: DataFrame, row_schema: StructType):
    envelope = debezium_envelope_schema(row_schema)
    return (
        raw_df 
        .filter(col("value").isNotNull())
        .select(from_json(col("value").cast("string"), envelope).alias("cdc"))
        .filter(col("cdc.after").isNotNull())# ignores deletes ('d') for now; after will be null for deletes
        .select(
            "cdc.after.*",
            col("cdc.op").alias("cdc_op"),
            (col("cdc.ts_ms") / 1000).cast("timestamp").alias("cdc_timestamp")
        )
    )

def latest_per_key(df: DataFrame, key_col: str) -> DataFrame:
    w = Window.partitionBy(key_col).orderBy(col("cdc_timestamp").desc())
    return (
        df.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )