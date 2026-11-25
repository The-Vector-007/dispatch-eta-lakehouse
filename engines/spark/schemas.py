from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    BooleanType,
    DecimalType,
    ArrayType
)

order_item_schema = StructType([
    StructField("item_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(10, 2), True),
])

order_lifecycle_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("consumer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    #the data contract mentions it can be null in it's type property
    StructField("dasher_id", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("items", ArrayType(order_item_schema), True),
    StructField("total_amount", DecimalType(10, 2), True),
    StructField("event_timestamp", StringType(), True),
])

dasher_telemetry_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("dasher_id", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("event_timestamp", StringType(), True),
])

def debezium_envelope_schema(row_schema: StructType) -> StructType:
    return StructType([
        StructField("before", row_schema, True),
        StructField("after", row_schema, True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True)
    ])
    
menu_item_cdc_schema = StructType([
    StructField("item_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("price", DecimalType(10, 2), True),
    StructField("is_available", BooleanType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
])

merchant_cdc_schema = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("cuisine_type", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("prep_time_baseline_mins", IntegerType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
])

dasher_cdc_schema = StructType([
    StructField("dasher_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
])

consumer_cdc_schema = StructType([
    StructField("consumer_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("zone_id", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
])