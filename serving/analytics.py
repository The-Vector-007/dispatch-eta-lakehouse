import os
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

import duckdb

GOLD_BASE_URI = os.getenv("GOLD_BASE_URI", "s3://lakehouse/gold").rstrip("/")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
S3_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
S3_REGION = os.getenv("AWS_REGION", "us-east-1")


def _normalize_value(val: Any) -> Any:
    if isinstance(val, Decimal):
        return float(val)
    return val


class GoldAnalyticsClient:
    """Read-only DuckDB client scanning Gold Delta tables directly from S3/SeaweedFS."""

    def __init__(self) -> None:
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute("INSTALL delta; LOAD delta;")
        self._conn.execute("INSTALL httpfs; LOAD httpfs;")

        parsed = urlparse(S3_ENDPOINT_URL)
        endpoint_host = parsed.netloc or parsed.path
        use_ssl = "true" if parsed.scheme == "https" else "false"

        self._conn.execute(
            f"""
            CREATE SECRET seaweedfs_gold (
                TYPE S3,
                KEY_ID '{S3_ACCESS_KEY}',
                SECRET '{S3_SECRET_KEY}',
                REGION '{S3_REGION}',
                ENDPOINT '{endpoint_host}',
                URL_STYLE 'path',
                USE_SSL {use_ssl}
            );
            """
        )

    def _query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cur = self._conn.cursor()
        try:
            rel = cur.execute(sql, params or [])
            cols = [desc[0] for desc in rel.description]
            rows = rel.fetchall()
            return [
                {col: _normalize_value(val) for col, val in zip(cols, row)}
                for row in rows
            ]
        finally:
            cur.close()

    def get_zone_daily_kpis(
        self, zone_id: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        uri = f"{GOLD_BASE_URI}/zone_daily_kpis"
        if zone_id:
            return self._query(
                f"SELECT * FROM delta_scan('{uri}') WHERE zone_id = ? LIMIT ?",
                [zone_id, limit],
            )
        return self._query(f"SELECT * FROM delta_scan('{uri}') LIMIT ?", [limit])

    def get_menu_item_performance(self, limit: int = 50) -> list[dict[str, Any]]:
        uri = f"{GOLD_BASE_URI}/menu_item_performance"
        return self._query(f"SELECT * FROM delta_scan('{uri}') LIMIT ?", [limit])

    def get_order_fulfillment(
        self, zone_id: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        uri = f"{GOLD_BASE_URI}/order_fulfillment"
        if zone_id:
            return self._query(
                f"SELECT * FROM delta_scan('{uri}') WHERE zone_id = ? LIMIT ?",
                [zone_id, limit],
            )
        return self._query(f"SELECT * FROM delta_scan('{uri}') LIMIT ?", [limit])

    def close(self) -> None:
        self._conn.close()