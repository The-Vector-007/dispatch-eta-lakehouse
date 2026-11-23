import os
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "marketplace-lakehouse") -> SparkSession:
    """Create a SparkSession configured for local WSL2, Kafka, Delta Lake, and SeaweedFS."""
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    s3_access_key = os.getenv("S3_ACCESS_KEY", "minioadmin")
    s3_secret_key = os.getenv("S3_SECRET_KEY", "minioadmin")

    # Spark 4.2.0 / Scala 2.13. All three move together with the pyspark and delta-spark
    # pins in pyproject.toml: the kafka connector must equal the pyspark version,
    # delta-spark_2.13 must equal the delta-spark version, and hadoop-aws must equal
    # spark-parent_2.13:4.2.0's <hadoop.version> (3.5.0) or S3A throws NoSuchMethodError.
    packages = ",".join([
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0",
        "io.delta:delta-spark_2.13:4.4.1",
        "org.apache.hadoop:hadoop-aws:3.5.0",
    ])

    spark = (
        SparkSession.builder
        .appName(app_name)
        # 1. Hardware caps for 16 GB WSL2
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        # 2. External connectors (Kafka, Delta, S3A)
        .config("spark.jars.packages", packages)
        # 3. Delta Lake catalog & extensions
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # 4. SeaweedFS (S3A) connection
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # 5. Required for Delta Lake atomic commits on S3-compatible object stores
        .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore")
        #6. For Terminal to print clean output
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    return spark