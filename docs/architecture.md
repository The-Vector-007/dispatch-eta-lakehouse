# Phase 1 architecture

Phase 1 builds the ingest substrate and the contracts. No transforms or serving code yet --
`engines/` and `serving/` are reserved directories.

## Topology

```
                    +-------------------------------+
  Postgres 16  ---> |  Debezium Connect 3.7.1       |
  marketplace_ops   |  pgoutput -> logical decoding  |
  (4 tables)        +---------------+---------------+
                                    |
                                    v  marketplace.public.{consumers,merchants,menu_items,dashers}
                           +--------+--------+
  stream_simulator.py ---> |   Kafka 4.4.0   |  3 partitions/topic, RF=1
  order_lifecycle_events   |   KRaft, 1 node |
  dasher_telemetry    ---> +--------+--------+
                                    |
                      (Phase 2)     v
                           engines/spark  --->  SeaweedFS s3://lakehouse   (Parquet/Delta)
                                          --->  Redis  merchant:eta:*, zone:surge:*
                                                       |
                                                       v
                                                   serving/
```

## Port map

| Host port | Service | Purpose |
|---|---|---|
| 19092 | Kafka | EXTERNAL listener, for producers on the host |
| 5432 | Postgres | `marketplace_ops`, user `admin` |
| 8083 | Debezium Connect | REST API, `make cdc-status` |
| 9000 | SeaweedFS | S3 API (container port 8333) |
| 9001 | SeaweedFS | Filer UI (container port 8888), MinIO-console stand-in |
| 6379 | Redis | Serving-layer key/value |

Kafka also listens on `kafka:9092` (INTERNAL) for in-network clients such as Connect, and
`:9093` (CONTROLLER), neither of which is published to the host. Anything inside the
compose network uses `kafka:9092`; anything on the host uses `localhost:19092`.

## Memory budget

This box reports **7.8Gi total**, not the 9Gi WSL cap that was assumed, and the Docker
daemon sees 8.33GB. Both JVMs are therefore held to a 512M max heap.

Measured with `docker stats --no-stream` on an idle-but-registered stack (CDC connector
running, no producer attached):

| Service | Heap / cap | Measured RSS |
|---|---|---|
| Debezium Connect | `-Xmx512M -Xms256M` | 1071 MiB |
| Kafka | `-Xmx512M -Xms256M` | 451 MiB |
| SeaweedFS | n/a (Go) | 162 MiB |
| Postgres | `shared_buffers=128MB` | 42 MiB |
| Redis | `maxmemory 256mb` | 13 MiB |
| **Total** | | **~1.7 GB** |

Connect sits at roughly double its 512M max heap, which is normal: metaspace, code cache,
thread stacks and direct byte buffers are all outside `-Xmx`. Budget JVM services at ~2x
their heap, not 1x.

That leaves about 4.2 GB free on this box for the Phase 2 Spark driver and executor.
Re-check with `docker stats --no-stream` before adding Spark.

## Deviations from the original Phase 1 spec

1. **MinIO -> SeaweedFS.** MinIO's community images are no longer anonymously pullable.
   Host ports and credentials are preserved, so the S3 contract is unchanged. Full evidence
   in `versions.md`.
2. **`minio/mc` -> `amazon/aws-cli`** for the one-shot bucket creation, following from (1).
3. **Debezium 2.7 -> 3.7.1.Final, from quay.io.** Needed to pair with a Kafka 4.x broker;
   `debezium/connect:2.7` does not exist as a tag on Docker Hub in any case.
4. **No floating tags.** `apache/kafka:latest` resolves to 4.4.0 today; it is pinned
   explicitly so the broker cannot drift out of alignment with the Connect runtime and the
   Phase 2 PySpark connector.

## Querying

See `querying.md` for reading the lakehouse with DuckDB (`make sql`, `make sql-ui`).

## Operational notes

- `make up` uses `--wait`, so it returns only once every healthcheck passes. This is what
  stops `make register-cdc` from racing Connect's startup.
- `s3-init` sits behind the `init` profile and is run by `make up` as
  `docker compose run --rm s3-init`, not as part of `up --wait`. This is deliberate:
  `--wait` counts any container that exits as a failed start, even on exit 0, so leaving
  the one-shot in the default set made `make up` fail on a clean bring-up. `make down`
  passes `--profile init --remove-orphans` so nothing is left behind.
- `make register-cdc` is safe to re-run: the second call returns HTTP 409 and the existing
  connector keeps running.
- All four source tables are `REPLICA IDENTITY FULL`, so update and delete CDC events carry
  a populated `before` block. Phase 2 change detection depends on this.
- `decimal.handling.mode=double` on the connector means `menu_items.price` arrives as a JSON
  number. Without it Debezium emits base64-encoded bytes.
