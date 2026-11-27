import os
from urllib.parse import urlparse

import duckdb

LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")


def get_duckdb_connection(
    database: str = ":memory:", with_views: bool = True
) -> duckdb.DuckDBPyConnection:
    """In-process SQL over the Delta tables on SeaweedFS.

    Read-only by design: the delta extension cannot write, and Spark owns the writes.
    Reads the same S3_* env vars as get_spark_session so both engines stay in step.
    """
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    s3_access_key = os.getenv("S3_ACCESS_KEY", "minioadmin")
    s3_secret_key = os.getenv("S3_SECRET_KEY", "minioadmin")

    # DuckDB's ENDPOINT wants host:port with no scheme; USE_SSL is what selects http.
    parsed = urlparse(s3_endpoint)
    host_port = parsed.netloc or parsed.path
    use_ssl = "true" if parsed.scheme == "https" else "false"

    con = duckdb.connect(database)
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL delta; LOAD delta;")
    con.execute(
        """
        CREATE OR REPLACE SECRET seaweedfs (
            TYPE s3,
            PROVIDER config,
            KEY_ID ?,
            SECRET ?,
            ENDPOINT ?,
            URL_STYLE 'path',
            USE_SSL """ + use_ssl + """,
            REGION 'us-east-1'
        )
        """,
        [s3_access_key, s3_secret_key, host_port],
    )
    if with_views:
        register_views(con)
    return con


def register_views(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Expose every Delta table in the bucket as a view, e.g. silver.dim_menu_items.

    The connection is in-memory, so views do not survive the process and every session
    re-registers. Discovery is by glob rather than a hardcoded list, so a new layer
    shows up without a code change.

    Keying off the _delta_log marker means only real Delta tables become views -
    Spark's checkpoints/ directories have no transaction log and are skipped.
    """
    marker = f"s3://{LAKEHOUSE_BUCKET}/*/*/_delta_log/*.json"
    files = con.execute("SELECT file FROM glob(?)", [marker]).fetchall()

    tables = sorted(
        {f.split("/_delta_log/")[0].removeprefix(f"s3://{LAKEHOUSE_BUCKET}/") for (f,) in files}
    )
    for schema in sorted({t.split("/")[0] for t in tables}):
        con.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
    for table in tables:
        schema, name = table.split("/", 1)
        con.execute(
            f'CREATE OR REPLACE VIEW "{schema}"."{name}" AS '
            f"SELECT * FROM delta_scan('{table_uri(table)}')"
        )
    return tables


def table_uri(table: str) -> str:
    """'silver/dim_menu_items' -> 's3://lakehouse/silver/dim_menu_items'.

    Note s3:// and not s3a:// - s3a is a Hadoop scheme the Spark jobs use and DuckDB
    does not understand.
    """
    return f"s3://{LAKEHOUSE_BUCKET}/{table.strip('/')}"


def scan(con: duckdb.DuckDBPyConnection, table: str, sql: str | None = None):
    """Query a Delta table by name, e.g. scan(con, "silver/dim_menu_items").

    Always goes through delta_scan, never read_parquet: read_parquet globs the whole
    prefix and so returns files the transaction log has tombstoned, which silently
    double-counts rows in any table Spark has MERGEd or overwritten.

    `sql` may be any query against the placeholder relation `t`.
    """
    relation = f"delta_scan('{table_uri(table)}')"
    if sql is None:
        return con.sql(f"SELECT * FROM {relation} AS t")
    return con.sql(sql.replace("{t}", f"{relation} AS t"))
