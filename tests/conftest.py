"""Fixtures for the Phase 5 suite.

Everything here runs offline: no Kafka, no Postgres, no SeaweedFS, no Redis. Delta tables
are written to pytest's `tmp_path` on local disk. Row builders and schemas live in
tests/helpers.py, not here -- see the note at the top of that module.
"""

from __future__ import annotations

from typing import Iterator

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> Iterator[SparkSession]:
    """One session-scoped SparkSession, Delta-enabled, with no S3A and no Kafka.

    It has to be a single session: a JVM holds one SparkContext, and a second
    `getOrCreate` with different configs silently returns the first session rather than
    applying them. So the SCD2 Delta test and the plain-DataFrame tests share this one.

    Deliberately not copied from engines/spark/session.py:
      - `spark.delta.logStore.class = S3SingleDriverLogStore` is for s3a://; these tests
        write to local disk, which wants Delta's default log store.
      - hadoop-aws and spark-sql-kafka are not loaded at all.

    The Delta jar resolves from the local Ivy cache. A cold cache needs one network fetch;
    that is the only point in the suite that is not offline.
    """
    session = (
        SparkSession.builder.appName("phase5-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.4.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
