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

### Why those pulls fail -- upstream context

The failures above are not a registry hiccup. Community reporting, checked 2026-12-03,
describes the community edition being wound down over about a year:

- source-only distribution from around **October 2025**, then maintenance mode
- the GitHub repository **archived in 2026** (reports say February or 25 April)
- `minio/minio` and `minio/mc` **deleted from Docker Hub around 11-12 September 2026**
- the **quay.io mirror frozen** near `RELEASE.2025-09-07`, anonymous pulls gated about
  24 September 2026 -- which is the 401 measured above
- MinIO's README now points at **AIStor Free**: proprietary, single-node, licence file on
  request
- the **licence itself did not change** -- AGPLv3 since 2021. What moved was features (the
  web console went to the paid product during 2025) and distribution

These are blog and issue-tracker reports, not MinIO announcements, and they disagree on exact
dates; the measured failures above are the dependable part. Treat "if MinIO becomes available
again" as unlikely: the realistic routes back are an archived third-party image, a community
fork such as `pgsty/minio`, or an AIStor licence request.

### What SeaweedFS does not do, and why it does not matter here

Reported gaps against MinIO are `SelectObjectContent`, full bucket policies / IAM, object
lock (partial) and lifecycle rules. Nothing in this stack uses any of them:

| Consumer | Needs | Status |
|---|---|---|
| Spark S3A (writes) | PUT, multipart, LIST, GET, DELETE | works |
| Delta commits | `S3SingleDriverLogStore` -- single driver, no DynamoDB lock, no conditional PUT | works |
| DuckDB `httpfs` + `delta` (reads) | GET w/ Range, ListObjectsV2 | works, in use |
| `deltalake` / delta-rs (reads) | LIST + GET Range via `object_store` | works, in use |
| `amazon/aws-cli` s3-init | CreateBucket | works, in use |

**Unverified, and worth testing before depending on it:** delta-rs *writes* to S3 want a
locking provider or conditional PUT (`If-None-Match`), and otherwise need
`AWS_S3_ALLOW_UNSAFE_RENAME`. SeaweedFS's conditional-PUT support has not been tested here.
It does not bite today because `ml/train_eta.py` only reads and Spark owns every write -- the
policy `engines/duckdb/session.py` already states. Object lock/WORM, lifecycle expiry, S3
Select, bucket replication or `mc admin` tooling would each force a re-evaluation.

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


## ML pins (ml/)

| Piece | Pin | Why |
|---|---|---|
| `lightgbm` | `>=4.7.0` | gradient-boosted ETA regressor; pulls `scipy` |
| `scikit-learn` | `>=1.9.1` | **not optional** -- `lgb.LGBMRegressor` is lightgbm's sklearn API and raises `LightGBMError: scikit-learn is required for lightgbm.sklearn` without it. Declaring `lightgbm` alone is not enough |
| `pandas` | `>=3.1.2` | see below |
| `numpy` | `>=2.5.5` | imported directly by `ml/features.py`, so declared not inherited |
| `deltalake[pyarrow]` | `>=1.7.0` | delta-rs; reads the gold table into pandas with no JVM |

Lower bounds only, following the rest of this file -- exact pins are reserved for the
binary-compatibility traps above.

**The locked Spark chain is unaffected, verified.** Base `pyspark` declares no
pandas/numpy/pyarrow requirement at all: every such requirement sits behind an extra (`sql`,
`connect`, `pandas-on-spark`, `pipelines`, `ml`), none of which is installed. And nothing in
the repo crosses the Spark/pandas boundary -- no `toPandas`, `pandas_udf`, `applyInPandas`,
`mapInPandas` or `pyspark.pandas` anywhere; `import pandas` appears only in `ml/*.py`.
Measured across all three `uv add` calls: pyspark 4.2.0, delta-spark 4.4.1, duckdb 2.0.1,
redis 8.2.0, confluent-kafka 2.16.2 and py4j held their locked versions, and the change was
purely additive. A post-install `get_spark_session()` + `read.format("delta")` against
`s3a://lakehouse/gold/dasher_eta_features` returned Spark 4.2.0 and 10 rows.

`deltalake` 1.7.0's core is **`arro3-core`-based rather than pyarrow**, but that does not make
it pyarrow-free: `DeltaTable.to_pandas()` raises
`ImportError: Pyarrow is required, install deltalake[pyarrow]` without it. Hence the
`deltalake[pyarrow]` extra, which resolves `pyarrow 26.0.1`. Still no conflict with Spark --
pyspark's `pyarrow>=18.0.0` sits in its uninstalled `sql` extra, and 26.x satisfies it anyway
should that extra ever be added.

### pandas 3.x: works here, but PySpark advises against it

pandas resolves to **3.1.2**, a major version bringing copy-on-write by default and a changed
default string dtype. Two findings, pulling opposite ways:

**It works.** `python -m ml.train_eta` trains and writes both artifacts, and
`python -m ml.predict_eta` returns a prediction. LightGBM 4.7.0's categorical handling and
`build_feature_frame`'s `astype("string")` -> `pd.Categorical` path are both fine on pandas 3.

**But PySpark explicitly recommends against it.** Starting a session emits:

```
FutureWarning: PySpark does not yet fully support pandas >= 3.0.0. Some features may not
work correctly. It is recommended to use pandas < 3.0.0 for now.
```

raised by `require_minimum_pandas_version()` via `pyspark/testing/utils.py`. The "some
features" are exactly the ones this repo does not use -- `toPandas`, pandas UDFs,
pandas-on-Spark -- so nothing is broken today, and Spark was verified reading Delta with
pandas 3.1.2 installed.

The floor is left at 3.1.2. Worth knowing that this is the same shape of problem as
"Delta's declared range is NOT its real compatibility" above, only inverted: here upstream
warns more broadly than the actual breakage. **If anything in `engines/` ever calls
`toPandas()` or a pandas UDF, pin `pandas>=2.2,<3` first** -- that is the trigger, not a
failure in `ml/`.

### Noted for later: dropping pyarrow

`DeltaTable.to_pandas()` warns that its pyarrow engine is deprecated and suggests
`engine="datafusion"`. Switching `ml/train_eta.py` to that engine would likely let the
`[pyarrow]` extra go entirely. Not done -- the engines differ in edge cases and the current
path is verified working.

A resolution preview is possible without touching the project: copy `pyproject.toml` and
`uv.lock` to a scratch directory, add the dependency there, run `uv lock`, and diff the
versions. `uv add --dry-run` does not exist in uv 0.12.5.

## On the inline credentials

`admin`/`password` and `minioadmin`/`minioadmin` are written literally into
`docker-compose.yml`. They are throwaway local-dev values for a stack that binds to
localhost, not secrets, and a `.env` indirection would buy nothing here. Anything that
later reaches a real endpoint does not belong in this file.
