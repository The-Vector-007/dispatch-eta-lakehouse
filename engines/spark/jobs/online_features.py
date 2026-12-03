from collections.abc import Callable
import os
from typing import Iterable
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.functions import col, from_json
from engines.spark.schemas import dasher_telemetry_schema, order_lifecycle_schema
from engines.spark.session import get_spark_session
from engines.spark.transforms.online_features import (
    build_dasher_activity_stream,
    finalize_dasher_activity_batch,
    build_zone_demand_stream,
    finalize_zone_demand_batch,
    build_zone_supply_stream,
    finalize_zone_supply_batch
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
FEATURE_TTL_SECONDS = 1800
CHECKPOINT_BASE = "s3a://lakehouse/checkpoints/online_features"

# Atomic Redis upsert:
# 1. Drop stale micro-batches where incoming window_end < stored timestamp
# 2. Write non-null fields via HSET
# 3. For zone hashes, recompute zone_demand_supply_ratio from both streams
# 4. Refresh key TTL so inactive entities expire automatically
UPSERT_FEATURE_LUA = """
local key = KEYS[1]
local ts_field = ARGV[1]
local new_ts = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local is_zone = tonumber(ARGV[4])

local cur_ts = tonumber(redis.call('HGET', key, ts_field) or '0')
if new_ts < cur_ts then
    return 0
end

local args = {}
for i = 5, #ARGV do
    table.insert(args, ARGV[i])
end
if #args > 0 then
    redis.call('HSET', key, unpack(args))
end

if is_zone == 1 then
    local orders = tonumber(redis.call('HGET', key, 'zone_recent_orders_15m') or '0')
    local avail = tonumber(redis.call('HGET', key, 'zone_available_dashers_15m') or '0')
    if avail > 0 then
        local ratio = string.format('%.4f', orders / avail)
        redis.call('HSET', key, 'zone_demand_supply_ratio', ratio)
    else
        redis.call('HDEL', key, 'zone_demand_supply_ratio')
    end
end

redis.call('EXPIRE', key, ttl)
return 1
"""

def _read_kafka_stream(spark: SparkSession, topic: str, schema) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_timestamp", col("event_timestamp").cast("timestamp"))
    )

def _write_partition_to_redis(
    rows: Iterable[Row],
    key_prefix: str,
    id_field: str,
    ts_field: str,
    is_zone: bool,
) -> None:
    row_list = list(rows)
    if not row_list:
        return

    import redis

    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    # Pre-load once per partition so pipelined EVALSHA never hits NOSCRIPT on a fresh Redis
    client.script_load(UPSERT_FEATURE_LUA)
    script = client.register_script(UPSERT_FEATURE_LUA)
    pipe = client.pipeline(transaction=False)

    for row in row_list:
        data = row.asDict()
        entity_id = data.pop(id_field, None)
        updated_at = data.pop("updated_at", 0) or 0
        if not entity_id:
            continue

        flat_kv: list[str] = [ts_field, str(updated_at)]
        for field, value in data.items():
            if value is not None:
                flat_kv.extend([field, str(value)])

        script(
            keys=[f"{key_prefix}:{entity_id}"],
            args=[
                ts_field,
                str(updated_at),
                str(FEATURE_TTL_SECONDS),
                "1" if is_zone else "0",
                *flat_kv,
            ],
            client=pipe,
        )

    pipe.execute()

def _make_foreach_batch(
    stream_name: str,
    finalize_fn: Callable[[DataFrame], DataFrame],
    key_prefix: str,
    id_field: str,
    ts_field: str,
    is_zone: bool,
) -> Callable[[DataFrame, int], None]:
    def _sink(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        final_df = finalize_fn(batch_df)
        final_df.foreachPartition(
            lambda rows: _write_partition_to_redis(
                rows, key_prefix, id_field, ts_field, is_zone
            )
        )
        print(f"[{stream_name}] Batch {batch_id} flushed to Redis")

    return _sink

def run_online_features_job() -> None:
    spark = get_spark_session("online-feature-store-sink")

    telemetry_stream = _read_kafka_stream(spark, "dasher_telemetry", dasher_telemetry_schema)
    order_events_stream = _read_kafka_stream(spark, "order_lifecycle_events", order_lifecycle_schema)

    dasher_query = (
        build_dasher_activity_stream(telemetry_stream)
        .writeStream.outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/dasher_activity")
        .trigger(processingTime="10 seconds")
        .foreachBatch(
            _make_foreach_batch(
                "dasher_activity",
                finalize_dasher_activity_batch,
                key_prefix="feature:dasher",
                id_field="dasher_id",
                ts_field="updated_at",
                is_zone=False,
            )
        )
        .start()
    )
    
    
    zone_demand_query = (
        build_zone_demand_stream(order_events_stream)
        .writeStream.outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/zone_demand")
        .trigger(processingTime="10 seconds")
        .foreachBatch(
            _make_foreach_batch(
                "zone_demand",
                finalize_zone_demand_batch,
                key_prefix="feature:zone",
                id_field="zone_id",
                ts_field="demand_updated_at",
                is_zone=True,
            )
        )
        .start()
    )
    
    zone_supply_query = (
        build_zone_supply_stream(telemetry_stream)
        .writeStream.outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/zone_supply")
        .trigger(processingTime="10 seconds")
        .foreachBatch(
            _make_foreach_batch(
                "zone_supply",
                finalize_zone_supply_batch,
                key_prefix="feature:zone",
                id_field="zone_id",
                ts_field="supply_updated_at",
                is_zone=True,
            )
        )
        .start()
    )
    
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for q in (dasher_query, zone_demand_query, zone_supply_query):
            if q.isActive:
                q.stop()
    
if __name__ == "__main__":
    run_online_features_job()