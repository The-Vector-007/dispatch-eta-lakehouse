import argparse
import heapq
import json
import math
import os
import random
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from typing import Any

# --- Configuration ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
ORDER_TOPIC = "order_lifecycle_events"
TELEMETRY_TOPIC = "dasher_telemetry"

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "marketplace_ops")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")

# Causal ETA drivers (minutes)
VEHICLE_BASE_MINS = {"car": 8.5, "scooter": 11.5, "bicycle": 17.0}
ZONE_OFFSET_MINS = {"zone_001": 0.0, "zone_002": 2.5, "zone_003": 4.0}

# Chaos rates
MALFORMED_JSON_RATE = 0.02
DUPLICATE_EVENT_RATE = 0.04
LATE_TELEMETRY_RATE = 0.03
CANCEL_RATE = 0.06


def _connect_postgres():
    try:
        import psycopg

        return psycopg.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
        )
    except ImportError:
        import psycopg2

        return psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
        )


def _fetch_dicts(cur, query: str) -> list[dict[str, Any]]:
    cur.execute(query)
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def load_reference_data() -> dict[str, Any]:
    """Load seeded consumers, merchants, dashers, and menu_items from marketplace_ops."""
    with _connect_postgres() as conn:
        with conn.cursor() as cur:
            consumers = _fetch_dicts(cur, "SELECT * FROM consumers")
            merchants = _fetch_dicts(cur, "SELECT * FROM merchants")
            dashers = _fetch_dicts(cur, "SELECT * FROM dashers")
            menu_items = _fetch_dicts(cur, "SELECT * FROM menu_items")

    if not (consumers and merchants and dashers and menu_items):
        raise RuntimeError(
            "One or more reference tables in marketplace_ops are empty. Seed Postgres first."
        )

    items_by_merchant: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in menu_items:
        items_by_merchant[item["merchant_id"]].append(item)

    dashers_by_zone: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for d in dashers:
        dashers_by_zone[d["zone_id"]].append(d)

    return {
        "consumers": consumers,
        "merchants": [m for m in merchants if items_by_merchant[m["merchant_id"]]],
        "dashers": dashers,
        "dashers_by_zone": dashers_by_zone,
        "items_by_merchant": items_by_merchant,
    }


class KafkaPublisher:
    """Thin wrapper supporting either confluent-kafka or kafka-python."""

    def __init__(self, bootstrap_servers: str) -> None:
        try:
            from confluent_kafka import Producer

            self._producer = Producer({"bootstrap.servers": bootstrap_servers})
            self._backend = "confluent"
        except ImportError:
            from kafka import KafkaProducer

            self._producer = KafkaProducer(bootstrap_servers=bootstrap_servers)
            self._backend = "kafka-python"

    def send(self, topic: str, key: str, raw_bytes: bytes) -> None:
        if self._backend == "confluent":
            self._producer.produce(topic=topic, key=key.encode("utf-8"), value=raw_bytes)
            self._producer.poll(0)
        else:
            self._producer.send(topic, key=key.encode("utf-8"), value=raw_bytes)

    def flush(self) -> None:
        self._producer.flush()


def _sample_order_items(merchant_items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], float]:
    chosen = random.sample(merchant_items, k=random.randint(1, min(3, len(merchant_items))))
    line_items = []
    total = 0.0
    for item in chosen:
        qty = random.randint(1, 3)
        price = float(item.get("unit_price", item.get("price", 10.0)))
        line_items.append(
            {
                "item_id": item["item_id"],
                "name": item["name"],
                "quantity": qty,
                "unit_price": round(price, 2),
            }
        )
        total += qty * price
    return line_items, round(total, 2)


class MarketplaceSimulator:
    """Shared causal event-time engine for both historical backfill and live streaming."""

    def __init__(self, ref: dict[str, Any], publisher: KafkaPublisher, sim_origin: datetime) -> None:
        self.ref = ref
        self.publisher = publisher
        self.sim_origin = sim_origin

        self.heap: list[tuple[datetime, int, str, dict[str, Any]]] = []
        self.seq = 0

        self.dasher_busy_until: dict[str, datetime] = {}
        self.dasher_recent_pings: dict[str, deque[tuple[datetime, str]]] = defaultdict(deque)
        self.zone_recent_orders: dict[str, deque[datetime]] = defaultdict(deque)

        self.stats = {
            "order_events": 0,
            "telemetry_events": 0,
            "delivered": 0,
            "cancelled": 0,
            "malformed": 0,
        }
        self.delivery_durations: list[float] = []

    def schedule(self, event_time: datetime, kind: str, ctx: dict[str, Any] | None = None) -> None:
        self.seq += 1
        heapq.heappush(self.heap, (event_time, self.seq, kind, ctx or {}))

    def emit(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        if random.random() < MALFORMED_JSON_RATE:
            self.publisher.send(topic, key, b'{"broken_json": true, ')
            self.stats["malformed"] += 1
            return

        raw = json.dumps(payload).encode("utf-8")
        self.publisher.send(topic, key, raw)
        if topic == ORDER_TOPIC:
            self.stats["order_events"] += 1
        else:
            self.stats["telemetry_events"] += 1

        if random.random() < DUPLICATE_EVENT_RATE:
            self.publisher.send(topic, key, raw)

    def process_event(self, sim_now: datetime, kind: str, ctx: dict[str, Any]) -> None:
        if kind == "HEARTBEAT":
            dasher = ctx["dasher"]
            d_id = dasher["dasher_id"]
            is_busy = self.dasher_busy_until.get(d_id, self.sim_origin) > sim_now
            status = "ON_DELIVERY" if is_busy else "AVAILABLE"

            pings = self.dasher_recent_pings[d_id]
            pings.append((sim_now, status))
            cutoff = sim_now - timedelta(minutes=15)
            while pings and pings[0][0] < cutoff:
                pings.popleft()

            event_ts = sim_now
            if random.random() < LATE_TELEMETRY_RATE:
                event_ts = sim_now - timedelta(minutes=random.uniform(1.0, 5.0))

            self.emit(
                TELEMETRY_TOPIC,
                d_id,
                {
                    "event_id": str(uuid.uuid4()),
                    "dasher_id": d_id,
                    "zone_id": dasher["zone_id"],
                    "status": status,
                    "event_timestamp": event_ts.isoformat(),
                },
            )

        elif kind == "NEW_ORDER":
            merchant = random.choice(self.ref["merchants"])
            consumer = random.choice(self.ref["consumers"])
            zone_id = merchant["zone_id"]
            zone_dashers = self.ref["dashers_by_zone"].get(zone_id) or self.ref["dashers"]
            free_dashers = [
                d for d in zone_dashers
                if self.dasher_busy_until.get(d["dasher_id"], self.sim_origin) <= sim_now
            ]
            dasher = random.choice(free_dashers or zone_dashers)

            order_id = f"o_{uuid.uuid4().hex[:12]}"
            items, total_amount = _sample_order_items(
                self.ref["items_by_merchant"][merchant["merchant_id"]]
            )

            z_orders = self.zone_recent_orders[zone_id]
            cutoff = sim_now - timedelta(minutes=15)
            while z_orders and z_orders[0] < cutoff:
                z_orders.popleft()
            competing_orders = len(z_orders)
            z_orders.append(sim_now)

            self.emit(
                ORDER_TOPIC,
                order_id,
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "consumer_id": consumer["consumer_id"],
                    "merchant_id": merchant["merchant_id"],
                    "dasher_id": None,
                    "zone_id": zone_id,
                    "status": "ORDER_PLACED",
                    "items": items,
                    "total_amount": total_amount,
                    "event_timestamp": sim_now.isoformat(),
                },
            )

            base_ctx = {
                "order_id": order_id,
                "consumer_id": consumer["consumer_id"],
                "merchant_id": merchant["merchant_id"],
                "dasher": dasher,
                "zone_id": zone_id,
                "total_amount": total_amount,
                "prep_baseline": float(merchant.get("prep_time_baseline_mins", 15.0)),
                "competing_orders": competing_orders,
            }

            if random.random() < CANCEL_RATE:
                self.schedule(sim_now + timedelta(minutes=random.uniform(1.0, 4.0)), "CANCELLED", base_ctx)
                return

            self.schedule(sim_now + timedelta(minutes=random.uniform(0.5, 1.5)), "MERCHANT_CONFIRMED", base_ctx)

        elif kind == "MERCHANT_CONFIRMED":
            self.emit(
                ORDER_TOPIC,
                ctx["order_id"],
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": ctx["order_id"],
                    "consumer_id": ctx["consumer_id"],
                    "merchant_id": ctx["merchant_id"],
                    "dasher_id": None,
                    "zone_id": ctx["zone_id"],
                    "status": "MERCHANT_CONFIRMED",
                    "items": [],
                    "total_amount": ctx["total_amount"],
                    "event_timestamp": sim_now.isoformat(),
                },
            )
            self.schedule(sim_now + timedelta(minutes=random.uniform(1.0, 3.0)), "DASHER_ASSIGNED", ctx)

        elif kind == "DASHER_ASSIGNED":
            dasher = ctx["dasher"]
            self.emit(
                ORDER_TOPIC,
                ctx["order_id"],
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": ctx["order_id"],
                    "consumer_id": ctx["consumer_id"],
                    "merchant_id": ctx["merchant_id"],
                    "dasher_id": dasher["dasher_id"],
                    "zone_id": ctx["zone_id"],
                    "status": "DASHER_ASSIGNED",
                    "items": [],
                    "total_amount": ctx["total_amount"],
                    "event_timestamp": sim_now.isoformat(),
                },
            )
            remaining_prep = max(2.0, ctx["prep_baseline"] - 3.0 + random.gauss(0, 2.0))
            self.schedule(sim_now + timedelta(minutes=remaining_prep), "FOOD_PICKED_UP", ctx)

        elif kind == "FOOD_PICKED_UP":
            dasher = ctx["dasher"]
            d_id = dasher["dasher_id"]
            zone_id = ctx["zone_id"]

            self.emit(
                ORDER_TOPIC,
                ctx["order_id"],
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": ctx["order_id"],
                    "consumer_id": ctx["consumer_id"],
                    "merchant_id": ctx["merchant_id"],
                    "dasher_id": d_id,
                    "zone_id": zone_id,
                    "status": "FOOD_PICKED_UP",
                    "items": [],
                    "total_amount": ctx["total_amount"],
                    "event_timestamp": sim_now.isoformat(),
                },
            )

            vehicle_base = VEHICLE_BASE_MINS.get(dasher["vehicle_type"], 12.0)
            zone_offset = ZONE_OFFSET_MINS.get(zone_id, 1.0)
            zone_dashers = self.ref["dashers_by_zone"].get(zone_id) or self.ref["dashers"]
            busy_in_zone = sum(
                1 for d in zone_dashers
                if self.dasher_busy_until.get(d["dasher_id"], self.sim_origin) > sim_now
            )
            zone_utilization = busy_in_zone / max(1, len(zone_dashers))

            pings = self.dasher_recent_pings[d_id]
            dasher_busy_ratio = (
                sum(1 for _, st in pings if st == "ON_DELIVERY") / len(pings) if pings else 0.0
            )

            delivery_mins = (
                vehicle_base
                + zone_offset
                + 0.45 * min(ctx["competing_orders"], 15)
                + 3.5 * zone_utilization
                + 2.5 * dasher_busy_ratio
                + random.gauss(0, 0.9)
            )
            delivery_mins = max(4.0, delivery_mins)

            deliver_t = sim_now + timedelta(minutes=delivery_mins)
            self.dasher_busy_until[d_id] = max(
                self.dasher_busy_until.get(d_id, self.sim_origin), deliver_t
            )
            self.schedule(deliver_t, "DELIVERED", {**ctx, "delivery_mins": delivery_mins})

        elif kind == "DELIVERED":
            dasher = ctx["dasher"]
            self.emit(
                ORDER_TOPIC,
                ctx["order_id"],
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": ctx["order_id"],
                    "consumer_id": ctx["consumer_id"],
                    "merchant_id": ctx["merchant_id"],
                    "dasher_id": dasher["dasher_id"],
                    "zone_id": ctx["zone_id"],
                    "status": "DELIVERED",
                    "items": [],
                    "total_amount": ctx["total_amount"],
                    "event_timestamp": sim_now.isoformat(),
                },
            )
            self.stats["delivered"] += 1
            self.delivery_durations.append(ctx["delivery_mins"])

        elif kind == "CANCELLED":
            self.emit(
                ORDER_TOPIC,
                ctx["order_id"],
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": ctx["order_id"],
                    "consumer_id": ctx["consumer_id"],
                    "merchant_id": ctx["merchant_id"],
                    "dasher_id": None,
                    "zone_id": ctx["zone_id"],
                    "status": "CANCELLED",
                    "items": [],
                    "total_amount": ctx["total_amount"],
                    "event_timestamp": sim_now.isoformat(),
                },
            )
            self.stats["cancelled"] += 1

    def summary(self) -> str:
        avg_dur = (
            sum(self.delivery_durations) / len(self.delivery_durations)
            if self.delivery_durations
            else 0.0
        )
        return (
            f"  Order events:     {self.stats['order_events']} "
            f"(delivered={self.stats['delivered']}, cancelled={self.stats['cancelled']})\n"
            f"  Telemetry events: {self.stats['telemetry_events']}\n"
            f"  Malformed chaos:  {self.stats['malformed']}\n"
            f"  Delivery mins:    mean={avg_dur:.2f}, "
            f"min={min(self.delivery_durations, default=0):.2f}, "
            f"max={max(self.delivery_durations, default=0):.2f}"
        )


def run_backfill(total_orders: int, sim_hours: float, seed: int) -> None:
    random.seed(seed)
    ref = load_reference_data()
    publisher = KafkaPublisher(KAFKA_BOOTSTRAP)

    sim_end = datetime.now(timezone.utc)
    sim_start = sim_end - timedelta(hours=sim_hours)
    total_sim_secs = sim_hours * 3600.0

    engine = MarketplaceSimulator(ref, publisher, sim_start)

    order_times: list[datetime] = []
    while len(order_times) < total_orders:
        offset_secs = random.uniform(0, max(60.0, total_sim_secs - 2400.0))
        phase = (offset_secs / total_sim_secs) * 2.0 * math.pi * 2.0
        accept_prob = 0.25 + 0.75 * (0.5 * (1.0 + math.sin(phase)))
        if random.random() < accept_prob:
            order_times.append(sim_start + timedelta(seconds=offset_secs))

    for t in sorted(order_times):
        engine.schedule(t, "NEW_ORDER")

    heartbeat_t = sim_start
    while heartbeat_t <= sim_end:
        for d in ref["dashers"]:
            engine.schedule(heartbeat_t + timedelta(seconds=random.uniform(0, 20)), "HEARTBEAT", {"dasher": d})
        heartbeat_t += timedelta(minutes=2)

    while engine.heap:
        sim_now, _, kind, ctx = heapq.heappop(engine.heap)
        if sim_now <= sim_end:
            engine.process_event(sim_now, kind, ctx)

    publisher.flush()
    print(f"Backfill complete ({sim_hours}h window ending {sim_end.strftime('%H:%M:%S UTC')}):\n{engine.summary()}")


def run_live(orders_per_min: float, heartbeat_secs: float, speed: float, seed: int) -> None:
    random.seed(seed)
    ref = load_reference_data()
    publisher = KafkaPublisher(KAFKA_BOOTSTRAP)

    start_wall = datetime.now(timezone.utc)
    start_mono = time.monotonic()
    engine = MarketplaceSimulator(ref, publisher, start_wall)

    # Seed immediate heartbeats + first order
    engine.schedule(start_wall, "HEARTBEAT_ROUND")
    engine.schedule(start_wall + timedelta(seconds=1.0), "LIVE_ORDER")

    last_log = start_mono
    print(
        f"Live streaming started (speed={speed}x, ~{orders_per_min} orders/sim-min, "
        f"heartbeats every {heartbeat_secs}s). Press Ctrl+C to stop."
    )

    try:
        while True:
            elapsed_real = time.monotonic() - start_mono
            sim_now = start_wall + timedelta(seconds=elapsed_real * speed)

            while engine.heap and engine.heap[0][0] <= sim_now:
                ev_time, _, kind, ctx = heapq.heappop(engine.heap)
                if kind == "HEARTBEAT_ROUND":
                    for d in ref["dashers"]:
                        engine.process_event(ev_time, "HEARTBEAT", {"dasher": d})
                    engine.schedule(ev_time + timedelta(seconds=heartbeat_secs), "HEARTBEAT_ROUND")
                elif kind == "LIVE_ORDER":
                    engine.process_event(ev_time, "NEW_ORDER", {})
                    gap_secs = random.expovariate(orders_per_min / 60.0)
                    engine.schedule(ev_time + timedelta(seconds=gap_secs), "LIVE_ORDER")
                else:
                    engine.process_event(ev_time, kind, ctx)

            now_mono = time.monotonic()
            if now_mono - last_log >= 10.0:
                print(
                    f"[{sim_now.strftime('%H:%M:%S UTC')}] "
                    f"orders={engine.stats['order_events']} "
                    f"delivered={engine.stats['delivered']} "
                    f"telemetry={engine.stats['telemetry_events']}"
                )
                last_log = now_mono

            time.sleep(0.2)
    except KeyboardInterrupt:
        publisher.flush()
        print(f"\nLive stream stopped:\n{engine.summary()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Causal marketplace simulator (backfill + live).")
    parser.add_argument("--mode", choices=["backfill", "live"], default="live")
    parser.add_argument("--orders", type=int, default=400, help="[backfill] Total orders to simulate")
    parser.add_argument("--sim-hours", type=float, default=4.0, help="[backfill] Window length ending at now")
    parser.add_argument("--orders-per-min", type=float, default=4.0, help="[live] Mean orders per simulated minute")
    parser.add_argument("--heartbeat-secs", type=float, default=15.0, help="[live] Dasher heartbeat interval (sim seconds)")
    parser.add_argument("--speed", type=float, default=1.0, help="[live] Clock multiplier (1=real-time, 30=30x faster)")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.mode == "backfill":
        run_backfill(total_orders=args.orders, sim_hours=args.sim_hours, seed=args.seed)
    else:
        run_live(
            orders_per_min=args.orders_per_min,
            heartbeat_secs=args.heartbeat_secs,
            speed=args.speed,
            seed=args.seed,
        )