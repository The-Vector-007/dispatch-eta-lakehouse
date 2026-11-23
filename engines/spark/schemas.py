from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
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