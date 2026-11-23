#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["confluent-kafka>=2.16"]
# ///
"""Streams order lifecycle and dasher telemetry into Kafka at ~5 events/sec.

Injects three defects on purpose -- duplicate event ids, late event timestamps and
malformed payloads -- so the downstream transforms have something real to defend
against. The rates are declared in contracts/schemas.json under `data_quality`.
"""

from __future__ import annotations

import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = "localhost:19092"
ORDERS_TOPIC = "order_lifecycle_events"
TELEMETRY_TOPIC = "dasher_telemetry"
EVENTS_PER_SEC = 5

DUPLICATE_RATE = 0.05
LATE_RATE = 0.05
MALFORMED_RATE = 0.02

# Mirrors infra/postgres/init.sql so this runs standalone, with no Postgres dependency.
_ZONES = ["zone_001"] * 3 + ["zone_002"] * 4 + ["zone_003"] * 3
CONSUMERS = {f"c_{i:03d}": z for i, z in enumerate(_ZONES, start=1)}
DASHERS = {f"d_{i:03d}": z for i, z in enumerate(_ZONES, start=1)}
MERCHANTS = {"m_001": "zone_001", "m_002": "zone_001", "m_003": "zone_002",
             "m_004": "zone_002", "m_005": "zone_003"}
MENU = {
    "m_001": [("mi_001", "Lamb Rogan Josh", 16.50), ("mi_002", "Paneer Tikka Masala", 14.00),
              ("mi_003", "Garlic Naan", 3.75)],
    "m_002": [("mi_004", "Beef Pho", 13.25), ("mi_005", "Crispy Spring Rolls", 6.50),
              ("mi_006", "Vermicelli Bowl", 12.00)],
    "m_003": [("mi_007", "Tagliatelle Bolognese", 19.00), ("mi_008", "Margherita Pizza", 15.50),
              ("mi_009", "Tiramisu", 8.25)],
    "m_004": [("mi_010", "Korean Fried Chicken", 17.75), ("mi_011", "Kimchi Pancake", 9.50),
              ("mi_012", "Bibimbap", 14.25)],
    "m_005": [("mi_013", "Carnitas Tacos", 11.00), ("mi_014", "Al Pastor Burrito", 12.75),
              ("mi_015", "Elote", 5.00)],
}
LIFECYCLE = ["ORDER_PLACED", "MERCHANT_CONFIRMED", "DASHER_ASSIGNED", "FOOD_PICKED_UP", "DELIVERED"]

open_orders: dict[str, dict] = {}
dasher_status = {d: "AVAILABLE" for d in DASHERS}
recent_event_ids: list[str] = []
counters = {"orders": 0, "telemetry": 0, "duplicate": 0, "late": 0, "malformed": 0}


def now_iso(offset: timedelta = timedelta()) -> str:
    return (datetime.now(timezone.utc) + offset).isoformat()


def start_order() -> dict:
    merchant = random.choice(list(MERCHANTS))
    zone = MERCHANTS[merchant]
    # Consumers order within their own zone; it keeps the surge signal interpretable.
    local = [c for c, z in CONSUMERS.items() if z == zone] or list(CONSUMERS)
    picks = random.sample(MENU[merchant], k=random.randint(1, 3))
    items = [{"item_id": i, "name": n, "quantity": random.randint(1, 3), "unit_price": p}
             for i, n, p in picks]
    return {
        "order_id": f"o_{uuid.uuid4().hex[:12]}",
        "consumer_id": random.choice(local),
        "merchant_id": merchant,
        "dasher_id": None,
        "zone_id": zone,
        "items": items,
        "total_amount": round(sum(i["quantity"] * i["unit_price"] for i in items), 2),
        "stage": 0,
    }


def advance(order: dict) -> str:
    """Move an order one step and return the status reached."""
    if random.random() < 0.04:
        order["stage"] = len(LIFECYCLE)
        return "CANCELLED"
    status = LIFECYCLE[order["stage"]]
    order["stage"] += 1
    if status == "DASHER_ASSIGNED":
        free = [d for d, z in DASHERS.items()
                if z == order["zone_id"] and dasher_status[d] == "AVAILABLE"]
        order["dasher_id"] = random.choice(free or list(DASHERS))
        dasher_status[order["dasher_id"]] = "ON_DELIVERY"
    elif status == "DELIVERED" and order["dasher_id"]:
        dasher_status[order["dasher_id"]] = "AVAILABLE"
    return status


def emit(producer: Producer, topic: str, key: str, payload: dict) -> None:
    """Apply the three chaos modes, then produce. Rates are independent by design."""
    if recent_event_ids and random.random() < DUPLICATE_RATE:
        payload["event_id"] = random.choice(recent_event_ids)
        counters["duplicate"] += 1
    if random.random() < LATE_RATE:
        payload["event_timestamp"] = now_iso(timedelta(minutes=-random.uniform(10, 20)))
        counters["late"] += 1
    if random.random() < MALFORMED_RATE:
        value = b'{"event_id": "' + payload["event_id"].encode() + b'", "order_i'
        counters["malformed"] += 1
    else:
        value = json.dumps(payload).encode()
    recent_event_ids.append(payload["event_id"])
    del recent_event_ids[:-200]
    producer.produce(topic, key=key.encode(), value=value)


def main() -> int:
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50,
                         "client.id": "stream-simulator"})
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    print(f"producing to {BOOTSTRAP} at ~{EVENTS_PER_SEC}/sec; ctrl-c to stop", flush=True)

    while running:
        # Roughly 2:1 order events to telemetry, and keep a backlog of orders in flight.
        if random.random() < 0.33:
            dasher = random.choice(list(DASHERS))
            emit(producer, TELEMETRY_TOPIC, dasher, {
                "event_id": str(uuid.uuid4()),
                "dasher_id": dasher,
                "zone_id": DASHERS[dasher],
                "status": dasher_status[dasher],
                "event_timestamp": now_iso(),
            })
            counters["telemetry"] += 1
        else:
            if len(open_orders) < 12 or random.random() < 0.25:
                order = start_order()
                open_orders[order["order_id"]] = order
            order = open_orders[random.choice(list(open_orders))]
            status = advance(order)
            emit(producer, ORDERS_TOPIC, order["order_id"], {
                "event_id": str(uuid.uuid4()),
                "order_id": order["order_id"],
                "consumer_id": order["consumer_id"],
                "merchant_id": order["merchant_id"],
                "dasher_id": order["dasher_id"],
                "zone_id": order["zone_id"],
                "status": status,
                "items": order["items"],
                "total_amount": order["total_amount"],
                "event_timestamp": now_iso(),
            })
            counters["orders"] += 1
            if order["stage"] >= len(LIFECYCLE):
                del open_orders[order["order_id"]]

        producer.poll(0)
        time.sleep(1 / EVENTS_PER_SEC)

    producer.flush(10)
    print(f"\nflushed. {counters}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
