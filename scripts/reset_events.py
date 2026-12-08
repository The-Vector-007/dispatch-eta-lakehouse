#!/usr/bin/env python3
"""Wipe event data so the pipeline can be replayed from a clean slate.

Deletes the Bronze / Silver-fact / Gold tables and the event-stream checkpoints, recreates
the two event topics with the contract's 3 partitions, and flushes Redis.

**CDC dimensions are preserved.** `silver/dim_*` and their checkpoints come from Debezium,
not from the simulator, and re-snapshotting them means re-registering the connector. Keeping
them is what makes `make reset-events && make backfill && make pipeline` a short loop. Gold
is fully deleted because every gold table is event-derived and `jobs.gold` rebuilds all four
with `mode("overwrite")`.

Deletion goes through the SeaweedFS filer's recursive DELETE rather than an S3 client, so
there is no boto3 dependency and the filer handles child-before-parent ordering itself.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import urllib.error
import urllib.request

FILER_URL = os.getenv("SEAWEED_FILER_URL", "http://localhost:9001").rstrip("/")
BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

EVENT_TOPICS = ("order_lifecycle_events", "dasher_telemetry")
TOPIC_PARTITIONS = 3
TOPIC_REPLICATION = 1

# Explicit allowlist rather than a wildcard sweep: a prefix only gets deleted if it is
# named here, so adding a table does not silently opt it into destruction.
EVENT_PREFIXES: tuple[str, ...] = (
    # Bronze: raw events plus both quarantine sinks.
    "bronze/order_events",
    "bronze/dasher_telemetry",
    "bronze/orders_quarantine",
    "bronze/dasher_quarantine",
    # Silver facts only. silver/dim_* is deliberately absent.
    "silver/fact_order_events",
    "silver/fact_order_items",
    "silver/fact_dasher_telemetry",
    # Gold: all event-derived, all rebuilt by jobs.gold.
    "gold/order_fulfillment",
    "gold/zone_daily_kpis",
    "gold/menu_item_performance",
    "gold/dasher_eta_features",
    # Checkpoints for the event streams. Without these the jobs resume at the old Kafka
    # offsets and silently ingest nothing after the topics are recreated.
    "checkpoints/bronze/orders",
    "checkpoints/bronze/dasher_telemetry",
    "checkpoints/silver/fact_orders",
    "checkpoints/silver/fact_telemetry",
    "checkpoints/online_features/dasher_activity",
    "checkpoints/online_features/zone_demand",
    "checkpoints/online_features/zone_supply",
)

# Any prefix containing one of these must never be deleted. This is a tripwire for a bad
# edit to EVENT_PREFIXES, not a filter applied to it.
PROTECTED_FRAGMENTS = ("/dim_", "silver/menu_items", "checkpoints/silver/dim")


def _guard_prefixes() -> None:
    offenders = [
        prefix
        for prefix in EVENT_PREFIXES
        if any(fragment in prefix for fragment in PROTECTED_FRAGMENTS)
    ]
    if offenders:
        raise SystemExit(
            f"refusing to run: EVENT_PREFIXES contains protected paths {offenders}. "
            "CDC dimensions must be preserved."
        )


def _filer_url(prefix: str) -> str:
    return f"{FILER_URL}/buckets/{BUCKET}/{prefix}/"


def delete_prefix(prefix: str, *, dry_run: bool) -> str:
    """Recursively delete one prefix. Returns a short status for the report."""
    url = f"{_filer_url(prefix)}?recursive=true&ignoreRecursiveError=true"
    if dry_run:
        return "would delete"

    request = urllib.request.Request(url, method="DELETE")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return f"deleted (HTTP {response.status})"
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return "absent"
        return f"FAILED (HTTP {exc.code})"
    except urllib.error.URLError as exc:
        return f"FAILED ({exc.reason})"


def recreate_topics(*, dry_run: bool) -> list[str]:
    """Delete then recreate the event topics at the contract's partition count.

    Recreating explicitly matters even though the broker has auto-create enabled: an
    auto-created topic gets `num.partitions` (1), not the 3 the contract specifies.
    """
    from confluent_kafka.admin import AdminClient, NewTopic

    report: list[str] = []
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = set(admin.list_topics(timeout=20).topics)
    present = [topic for topic in EVENT_TOPICS if topic in existing]

    if dry_run:
        return [
            f"would recreate {topic} "
            f"({TOPIC_PARTITIONS}p, currently {'present' if topic in existing else 'absent'})"
            for topic in EVENT_TOPICS
        ]

    if present:
        for topic, future in admin.delete_topics(present, operation_timeout=30).items():
            try:
                future.result()
                report.append(f"{topic}: deleted")
            except Exception as exc:  # noqa: BLE001 - surfaced in the report
                report.append(f"{topic}: delete FAILED ({exc})")

        # Deletion is asynchronous; creating before the metadata settles fails.
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            still_there = set(admin.list_topics(timeout=20).topics) & set(present)
            if not still_there:
                break
            time.sleep(1)
        else:
            report.append(f"WARNING: {sorted(still_there)} still present after 60s")

    new_topics = [
        NewTopic(topic, num_partitions=TOPIC_PARTITIONS, replication_factor=TOPIC_REPLICATION)
        for topic in EVENT_TOPICS
    ]
    for topic, future in admin.create_topics(new_topics, operation_timeout=30).items():
        try:
            future.result()
            report.append(f"{topic}: created ({TOPIC_PARTITIONS} partitions)")
        except Exception as exc:  # noqa: BLE001 - surfaced in the report
            report.append(f"{topic}: create FAILED ({exc})")
    return report


def flush_redis(*, dry_run: bool) -> str:
    import redis

    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, socket_timeout=5)
    try:
        size = client.dbsize()
        if dry_run:
            return f"would flush {size} keys"
        client.flushdb()
        return f"flushed {size} keys -> dbsize {client.dbsize()}"
    except Exception as exc:  # noqa: BLE001 - surfaced in the report
        return f"FAILED ({exc})"
    finally:
        client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--yes",
        action="store_true",
        help="actually delete; without it the script only prints what it would do",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="explicitly print the plan and change nothing (the default without --yes)",
    )
    args = parser.parse_args()

    _guard_prefixes()
    dry_run = args.dry_run or not args.yes

    print(f"filer : {FILER_URL}/buckets/{BUCKET}")
    print(f"kafka : {KAFKA_BOOTSTRAP}")
    print(f"redis : {REDIS_HOST}:{REDIS_PORT}")
    print(f"mode  : {'DRY RUN (pass --yes to execute)' if dry_run else 'DELETING'}\n")

    print("lakehouse prefixes:")
    failures = 0
    for prefix in EVENT_PREFIXES:
        status = delete_prefix(prefix, dry_run=dry_run)
        failures += status.startswith("FAILED")
        print(f"  {prefix:48} {status}")

    print("\nkafka topics:")
    for line in recreate_topics(dry_run=dry_run):
        print(f"  {line}")
        failures += "FAILED" in line

    print("\nredis:")
    redis_status = flush_redis(dry_run=dry_run)
    print(f"  {redis_status}")
    failures += redis_status.startswith("FAILED")

    print("\npreserved: silver/dim_* and their CDC checkpoints")
    if dry_run:
        print("nothing was changed. re-run with --yes to execute.")
    else:
        print("next: make backfill && make pipeline")
        print("note: restart jobs.online_features -- its checkpoints were removed.")

    if failures:
        print(f"\n{failures} step(s) failed.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
