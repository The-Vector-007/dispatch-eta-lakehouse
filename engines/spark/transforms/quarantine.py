from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, when, current_timestamp, try_to_timestamp
from pyspark.sql.types import StringType
from engines.spark.schemas import order_lifecycle_schema, dasher_telemetry_schema

# try_to_timestamp, not to_timestamp: Spark 4 runs with spark.sql.ansi.enabled=true, where
# to_timestamp raises DateTimeException on a malformed string instead of returning null.
# That would kill the job on exactly the rows this module exists to quarantine, and the
# .when(...isNull()) branch below could never fire. try_to_timestamp returns null instead.


def parse_and_route_orders(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    
    raw_df = raw_df.withColumn(
        "raw_payload",
        col("value").cast(StringType())
    )
    
    parsed_df = raw_df.select(
        col("raw_payload"),
        from_json(
            col("raw_payload"),
            order_lifecycle_schema
        ).alias("parsed"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    )
    
    valid_status = [
            "ORDER_PLACED",
            "MERCHANT_CONFIRMED",
            "DASHER_ASSIGNED",
            "FOOD_PICKED_UP",
            "DELIVERED",
            "CANCELLED"
          ]
    
    validated_df = parsed_df.withColumn(
        "failure_reason",
        #malformed json should be flagged
        when(
            col("parsed").isNull() | 
            (col("parsed.event_id").isNull() 
             & col("parsed.order_id").isNull() 
             & col("parsed.status").isNull()),
            "MALFORMED_JSON"   
        )
        #missing required fields are flagged
        .when(
            col("parsed.event_id").isNull(),
            "event id is required"
        )
        .when(
            col("parsed.order_id").isNull(),
            "order id is required"
        )
        .when(
            col("parsed.consumer_id").isNull(),
            "consumer id is required"
        )
        .when(
            col("parsed.merchant_id").isNull(),
            "merchant id is required"
        )
        .when(
            col("parsed.zone_id").isNull(),
            "zone id is required"
        )
        .when(
            col("parsed.status").isNull(),
            "status is required"
        )
        .when(
            col("parsed.items").isNull(),
            "items are required"
        )
        .when(
            col("parsed.total_amount").isNull(),
            "total_amount is required"
        )
        #invalid timestamp are flagged
        .when(
            try_to_timestamp(col("parsed.event_timestamp")).isNull(),
            "event timestamp is required"
        )
        #invalid status are flagged
        .when(
            ~col("parsed.status").isin(valid_status),
            "status is invalid"
        )
        #invalid amount is flagged
        .when(
            col("parsed.total_amount") <= 0,
            "Amount is zero or negative"
        )
        .otherwise(None)
    )
    
    valid_df = (
        validated_df
        .filter(col("failure_reason").isNull())
        .select(
            "parsed.*",
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp")
        )
        .withColumn(
            "event_timestamp",
            try_to_timestamp(col("event_timestamp"))
        )
        .withColumn("ingested_at", current_timestamp())
    )
    
    quarantine_df = (
        validated_df
        .filter(col("failure_reason").isNotNull())
        .select(
            col("raw_payload"),
            col("parsed"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
            col("failure_reason")
        )
        .withColumn("ingested_at", current_timestamp())
    )

    return valid_df, quarantine_df


def parse_and_route_dasher_telemetry(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:

    raw_df = raw_df.withColumn(
        "raw_payload",
        col("value").cast(StringType())
    )

    parsed_df = raw_df.select(
        col("raw_payload"),
        from_json(
            col("raw_payload"),
            dasher_telemetry_schema
        ).alias("parsed"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    )

    valid_status = [
            "AVAILABLE",
            "ON_DELIVERY"
          ]

    validated_df = parsed_df.withColumn(
        "failure_reason",
        #malformed json should be flagged
        when(
            col("parsed").isNull() |
            (col("parsed.event_id").isNull()
             & col("parsed.dasher_id").isNull()
             & col("parsed.status").isNull()),
            "MALFORMED_JSON"
        )
        #missing required fields are flagged - the contract requires all five
        .when(
            col("parsed.event_id").isNull(),
            "event id is required"
        )
        .when(
            col("parsed.dasher_id").isNull(),
            "dasher id is required"
        )
        .when(
            col("parsed.zone_id").isNull(),
            "zone id is required"
        )
        .when(
            col("parsed.status").isNull(),
            "status is required"
        )
        #invalid timestamp are flagged
        .when(
            try_to_timestamp(col("parsed.event_timestamp")).isNull(),
            "event timestamp is required"
        )
        #invalid status are flagged
        .when(
            ~col("parsed.status").isin(valid_status),
            "status is invalid"
        )
        .otherwise(None)
    )

    valid_df = (
        validated_df
        .filter(col("failure_reason").isNull())
        .select(
            "parsed.*",
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp")
        )
        .withColumn(
            "event_timestamp",
            try_to_timestamp(col("event_timestamp"))
        )
        .withColumn("ingested_at", current_timestamp())
    )

    quarantine_df = (
        validated_df
        .filter(col("failure_reason").isNotNull())
        .select(
            col("raw_payload"),
            col("parsed"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
            col("failure_reason")
        )
        .withColumn("ingested_at", current_timestamp())
    )

    return valid_df, quarantine_df