# Pinned versions and why

Nothing in `docker-compose.yml` uses a floating tag. The broker, the Kafka Connect runtime
and (from Phase 2) the PySpark Kafka connector all have to speak the same protocol
generation, and a floating tag that silently moves one of them produces failures that do
not point at their cause.

| Component | Pin | Registry | Notes |
|---|---|---|---|
| Kafka broker | `apache/kafka:4.4.0` | Docker Hub | KRaft combined mode, single node |
| Debezium Connect | `quay.io/debezium/connect:3.7.1.Final` | **quay.io** | Docker Hub's `debezium/connect` stops at `3.0.0.Final` |
| Postgres | `postgres:16` | Docker Hub | `wal_level=logical` |
| Object store | `chrislusf/seaweedfs:4.55` | Docker Hub | MinIO replacement, see below |
| S3 init | `amazon/aws-cli:latest` | Docker Hub | One-shot bucket creation |
| Redis | `redis:7-alpine` | Docker Hub | Capped at 256MB |
| Producer | `confluent-kafka>=2.16` | PyPI | `cp314` wheels exist, so it runs on this box's system Python 3.14.4 |

## The broker >= client rule

Kafka brokers serve clients at their own version or older, but the reverse is not
dependable: a client newer than the broker can negotiate for APIs the broker does not
implement. Both ends of the version range were available here (4.1.2 and 4.4.0), so the
broker is pinned to the **newer** 4.4.0. That makes it safe against whatever 4.x
`kafka-clients` Debezium 3.7.1 bundles and against Spark's older bundled client, rather
than depending on a specific pairing holding.

Verified bundled client in `quay.io/debezium/connect:3.7.1.Final`:

```
kafka-clients-4.3.1.jar
```

A 4.3.1 client against a 4.4.0 broker, which is the safe direction. Note this makes the
choice load-bearing rather than cosmetic: the other candidate, `apache/kafka:4.1.2`, would
have put a **4.3.1 client against a 4.1.2 broker** -- the unsafe direction. Do not drop the
broker below the client version bundled here.

## MinIO was replaced, not chosen against

MinIO's community images are no longer anonymously pullable. Measured on 2026-11-23:

- `docker manifest inspect minio/minio:latest` -> `denied: requested access to the resource is denied` / `unauthorized: authentication required`
- same for `minio/mc:latest`, and for pinned `RELEASE.*` tags
- `https://hub.docker.com/v2/repositories/minio/minio/` -> HTTP 404, `object not found`
- `https://quay.io/api/v1/repository/minio/minio/tag/` -> HTTP 401, `Requires authentication`
- control: `redis:7-alpine` resolved fine in the same shell, so this is not local networking

SeaweedFS replaces it because it takes **static** access keys (Garage requires a
`layout assign` + `key import` dance and has no static root user), and because it is
documented working with Spark `s3a` and Trino, which is what Phase 2 needs. LocalStack was
rejected on memory: 500MB-1GB RSS against a 7.8Gi box.

Host ports preserve the original contract: **9000** is the S3 API (container 8333) and
**9001** is the filer UI (container 8888), standing in for the MinIO console.

Credentials stay `minioadmin`/`minioadmin` so the S3 config is a drop-in if MinIO becomes
available again.

## Phase 2 (Spark) pins

Standardised on **Spark 4.2.0 / Scala 2.13**. Python pins live in `pyproject.toml`, the
matching JVM coordinates in `engines/spark/session.py`, and the toolchain in `.mise.toml`.

| Piece | Pin | Why |
|---|---|---|
| Python | `3.12.14` | pyspark 4.2.0 classifiers cover 3.10-3.14 |
| Java | `temurin-21.0.12+101.0.LTS` | Spark 4.x requires 17+ |
| `pyspark` | `4.2.0` | the Spark that delta-spark 4.4.1 is compiled against |
| `delta-spark` | `4.4.1` | its POM declares `spark-sql_2.13:4.2.0` |
| `spark-sql-kafka-0-10_2.13` | `4.2.0` | **must equal** the pyspark pin |
| `delta-spark_2.13` | `4.4.1` | **must equal** the delta-spark pin |
| `hadoop-aws` | `3.5.0` | **must equal** `spark-parent_2.13:4.2.0`'s `<hadoop.version>` |

Three rules, each learned from a failure mode that does not name itself:

1. **`pyspark` == `spark-sql-kafka-0-10_2.13`.** The connector is not independently
   versionable.
2. **`hadoop-aws` tracks Spark's bundled Hadoop**, read from the `spark-parent` POM --
   3.5.0 for Spark 4.2.0, 3.4.2 for Spark 4.1.x, 3.3.4 for Spark 3.5.x. It moves on *every*
   Spark minor, so re-read the POM on each bump.
3. **Scala suffix follows the Spark major.** Spark 4.x is Scala 2.13 only, so `_2.12`
   artifacts silently belong to the 3.5.x line.

### Delta's declared range is NOT its real compatibility

`delta-spark` is the binding constraint, and its PyPI metadata is **too permissive to trust**.
4.4.1 declares `pyspark<=4.2.0,>=4.0.1`, but its JAR is compiled against `spark-sql_2.13:4.2.0`.
Running it on PySpark 4.1.2 installs and imports fine, then dies on the first Delta *write*:

```
java.lang.NoSuchMethodError: 'void org.apache.spark.sql.execution.datasources
  .DataSourceUtils$.mergeWriteOptionsIntoHadoopConf(...)'
```

So pick the PySpark version from **Delta's POM**, not from its `requires_dist`:

```
curl -s https://repo1.maven.org/maven2/io/delta/delta-spark_2.13/<v>/delta-spark_2.13-<v>.pom \
  | grep -A1 'spark-sql_2.13'
```

Observed mapping: delta 4.4.1 -> Spark 4.2.0 · 4.3.1/4.2.0/4.1.0 -> Spark 4.1.0 ·
4.0.0 -> Spark 4.0.0 · 3.3.x -> Spark 3.5.x. Note PySpark 4.3.0 has *no* Delta release at all.

`spark.delta.logStore.class` in `session.py` still uses the Delta 1.x class path
(`org.apache.spark.sql.delta.storage.S3SingleDriverLogStore`). A Delta write to `s3a://`
was verified working with it on 4.4.1, so it is left as-is; Delta's own default for the
`s3a` scheme is the same single-driver store either way.


## On the inline credentials

`admin`/`password` and `minioadmin`/`minioadmin` are written literally into
`docker-compose.yml`. They are throwaway local-dev values for a stack that binds to
localhost, not secrets, and a `.env` indirection would buy nothing here. Anything that
later reaches a real endpoint does not belong in this file.
