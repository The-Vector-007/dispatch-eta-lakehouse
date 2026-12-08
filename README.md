# Dispatch ETA Lakehouse

A full three-sided food-delivery data platform that runs entirely on one laptop for $0: Postgres CDC and a causal event simulator feed a Kafka → Bronze → Silver → Gold medallion lakehouse on Delta Lake, which trains a LightGBM delivery-time model. The same features are computed a second time as a streaming online store in Redis, so the model scores live requests in **~1.3 ms** through FastAPI with no training-serving skew.

[![CI](https://github.com/The-Vector-007/dispatch-eta-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/The-Vector-007/dispatch-eta-lakehouse/actions/workflows/ci.yml)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.2.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.4.1-00ADD4?logo=delta&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-4.4.0-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-3.7.1-D24939)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![LightGBM](https://img.shields.io/badge/LightGBM-4.7.0-9ACD32)
![FastAPI](https://img.shields.io/badge/FastAPI-0.165-009688?logo=fastapi&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0.1-FFF000?logo=duckdb&logoColor=black)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

---

## Architecture

```mermaid
flowchart TB
    subgraph sources["Sources"]
        PG[("Postgres 16<br/>marketplace_ops")]
        SIM["MarketplaceSimulator<br/>causal event-time heap"]
    end

    DBZ["Debezium 3.7<br/>pgoutput CDC"]
    KAFKA{{"Kafka 4.4 (KRaft)<br/>order_lifecycle_events · dasher_telemetry<br/>marketplace.public.*"}}

    PG --> DBZ --> KAFKA
    SIM --> KAFKA

    subgraph batch["Offline / batch — medallion on Delta Lake (SeaweedFS S3)"]
        BRONZE["<b>Bronze</b><br/>bronze/order_events<br/>bronze/dasher_telemetry"]
        DLQ[["Quarantine DLQ<br/>orders_quarantine<br/>dasher_quarantine"]]
        SILVER["<b>Silver</b><br/>watermarked dedup facts<br/>+ SCD Type 2 dim_menu_items"]
        GOLD["<b>Gold</b><br/>zone_daily_kpis · menu_item_performance<br/>order_fulfillment · dasher_eta_features"]
        TRAIN["LightGBM trainer<br/>ml/train_eta.py"]

        BRONZE -- "schema/contract failures" --> DLQ
        BRONZE --> SILVER --> GOLD --> TRAIN
    end

    subgraph online["Online / serving"]
        STREAM["Spark Structured Streaming<br/>15m sliding windows"]
        REDIS[("Redis<br/>atomic Lua upserts<br/>feature:zone:* · feature:dasher:*")]
        DUCK["DuckDB<br/>delta_scan over Gold"]
        API["FastAPI<br/>serving/app.py"]
        DASH["Streamlit ops dashboard"]

        STREAM --> REDIS --> API
        DUCK --> API --> DASH
    end

    KAFKA --> BRONZE
    KAFKA --> STREAM
    GOLD --> DUCK
    TRAIN -- "eta_model.txt + metadata.json" --> API
```

Layer-by-layer design notes — what each medallion tier guarantees and the contracts between
them — are in [docs/architecture.md](docs/architecture.md).

---

## Key engineering decisions

**Zero training-serving skew.** The target is `delivery_duration_mins = delivered_at - picked_up_at`, so a prediction is made *at pickup*. Every point-in-time feature in `build_dasher_eta_features` — zone supply, zone demand and dasher activity — is therefore windowed on `[picked_up_at - 15m, picked_up_at]`, and `hour` / `day_of_week` are derived from `picked_up_at` too. Anchoring any of them on `placed_at` would train on a different moment than the one `ml/predict_eta.py` scores at. The suite pins both edges of the window as inclusive and asserts a ping one minute after pickup is excluded.

**Atomic online feature store.** Zone supply and zone demand are produced by two independent Spark queries writing to the *same* Redis hash. A read-modify-write from either would clobber the other, so writes go through a registered Lua script that merges fields and refreshes the TTL in a single round trip — `engines/spark/jobs/online_features.py`.

**Sub-2 ms serving path.** The predictor keeps a warm Redis connection pool and encodes a single request straight into a `(1, 15)` NumPy array via `build_feature_vector`, skipping pandas DataFrame construction entirely. A warm call measures **1.28 ms end to end — 0.79 ms Redis + 0.49 ms LightGBM** (median 1.64 ms over a 12-call sample), against roughly 42 ms for the earlier pandas-based path.

**Causal chaos simulator.** `producers/stream_simulator.py` drives orders and dasher telemetry off a shared event-time heap, so a single engine serves both a 4-hour historical backfill (`make backfill`) and continuous real-time streaming (`make produce`). It injects malformed JSON, duplicate `event_id`s and late arrivals on purpose — the defects the Bronze quarantine and the watermarked Silver dedup exist to absorb — while keeping event times monotonic enough that the watermarks never collide.

---

## Live proof

Offline, the shipped model (`ml/artifacts/metadata.json`, Delta version 2) scores a
**validation MAE of 1.24 minutes** (RMSE 1.56) predicting `delivery_duration_mins` on a
chronological 281/71 split of 352 delivered orders — and serves that prediction live in
**1.28 ms**.

![Live dispatch and ETA prediction](docs/images/dashboard_live.png)
*Live Redis zone supply/demand on a 15-minute window (TTL counting down), and a prediction served in 1.39 ms with both cache sides hit.*

![Zone daily KPIs](docs/images/dashboard_kpis.png)
*Gold marts read straight from Delta via DuckDB `delta_scan` — 422 orders, $18.5k GMV, 23.44 min average delivery across three zones.*

![FastAPI OpenAPI docs](docs/images/api_docs.png)
*All six routes, generated from the pydantic schemas in `serving/schemas.py`.*

The model separates vehicle classes causally — identical request, only `vehicle_type` changed:

```jsonc
// POST /predict/eta  {"vehicle_type": "car", ...}      -> 14.03 mins
// POST /predict/eta  {"vehicle_type": "bicycle", ...}  -> 21.54 mins
{
  "predicted_delivery_mins": 14.0268,
  "latency_ms": { "redis_fetch": 0.786, "model_inference": 0.489, "total": 1.275 },
  "cache_hits": { "zone": true, "dasher": true },
  "model_delta_version": 2,
  "features_used": {
    "zone_id": "zone_001", "vehicle_type": "car", "hour": 12, "day_of_week": 3,
    "zone_active_dashers_15m": 3.0, "zone_available_dashers_15m": 3.0,
    "zone_recent_orders_15m": 1.0, "zone_demand_supply_ratio": 0.3333,
    "dasher_pings_15m": 4.0, "dasher_busy_ping_ratio_15m": 0.0
  }
}
```

---

## Project structure

```
.
├── contracts/schemas.json          # event contracts + the defect rates the producer injects
├── docker-compose.yml              # Kafka, Postgres, Debezium Connect, SeaweedFS, Redis
├── infra/                          # init.sql, Debezium connector, SeaweedFS S3 identities
├── producers/stream_simulator.py   # causal backfill + live simulator
├── engines/
│   ├── spark/
│   │   ├── session.py schemas.py   # pinned SparkSession, shared StructTypes
│   │   ├── transforms/             # quarantine · silver_facts · scd2 · gold · online_features
│   │   └── jobs/                   # bronze_ingest · silver_facts · silver_dims · gold · online_features
│   └── duckdb/                     # read-only delta_scan session + browser UI
├── ml/                             # features.py · train_eta.py · predict_eta.py
├── serving/                        # app.py · schemas.py · analytics.py · dashboard.py
├── scripts/reset_events.py         # wipe event data, keep CDC dimensions
├── tests/                          # 112 offline tests, no Kafka/S3/Redis required
└── docs/                           # versions.md · architecture.md · querying.md · images/
```

### API endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health` | Model metadata + Redis reachability; reports `degraded` rather than failing when Redis is down |
| `POST` | `/predict/eta` | ETA prediction with per-stage latency and cache-hit breakdown |
| `GET` | `/features/live/{zone_id}` | Raw Redis feature hash for a zone, with remaining TTL; `404` on a cold cache |
| `GET` | `/analytics/zones/kpis` | `gold/zone_daily_kpis` (optional `zone_id`, `limit`) |
| `GET` | `/analytics/menu/performance` | `gold/menu_item_performance` (`limit`) |
| `GET` | `/analytics/orders/fulfillment` | `gold/order_fulfillment` (optional `zone_id`, `limit`) |

Gold routes return `503` when the Delta scan fails, so object-store trouble reads as unavailability rather than a server error.

---

## Quickstart

Requires Docker, [mise](https://mise.jdx.dev) and [uv](https://docs.astral.sh/uv/). `mise` provisions Python 3.12.14 and Temurin 21 (PySpark needs the JVM); `uv sync` builds the venv. Every version pin and the failure it prevents is documented in [docs/versions.md](docs/versions.md).

```bash
make up              # start Kafka, Postgres, Debezium, SeaweedFS, Redis; wait for healthy
make register-cdc    # register the Debezium connector (idempotent)
make silver-dims     # build silver/dim_* from CDC          [exits on its own]

make backfill        # 4 hours of simulated history into Kafka
make pipeline        # Bronze -> Silver facts -> Gold -> LightGBM   [exits on its own]

make serve           # FastAPI on :8000  (docs at /docs)    [runs until ctrl-c]
make dashboard       # Streamlit ops dashboard on :8501     [runs until ctrl-c]

make online-features # Kafka -> Redis feature store         [runs until ctrl-c]
make produce         # continuous live stream               [runs until ctrl-c]
```

**`make silver-dims` has to run before `make pipeline` on a fresh clone** — `gold` joins
against `silver/dim_merchants`, `dim_dashers` and `dim_menu_items`, and the event replay in
`make pipeline` never builds them. It terminates by itself (`trigger(availableNow=True)`), so
re-run it whenever the Postgres reference data changes.

The last four targets each run until interrupted, so give them their own terminals.
`make online-features` and `make produce` are the pair that keeps the Redis online store warm
(features carry a 30-minute TTL); `make serve` degrades gracefully to cold-start defaults
without them.

| Command | What it does |
|---|---|
| `make silver-dims` | Build `silver/dim_*` from the Debezium CDC topics; exits on its own |
| `make online-features` | Stream Kafka → Redis feature store; runs until `ctrl-c` |
| `make test` | 112 offline tests — no Kafka, Postgres, S3 or Redis |
| `make sql` / `make sql-ui` | DuckDB REPL / browser UI, pre-wired to the lakehouse — see [docs/querying.md](docs/querying.md) |
| `make topics` / `make cdc-status` / `make logs` | Diagnostics |
| `make reset-events` | Wipe event Bronze/Silver/Gold + event checkpoints, recreate topics, flush Redis — **keeps CDC dimensions** |
| `make down` | Tear down containers **and volumes** |

### Testing

```bash
make test        # or: uv run pytest -v
```

The suite is fully offline and runs under `filterwarnings = ["error"]`. Delta tables are written to `tmp_path` on local disk; the FastAPI tests mock `ETAPredictor` and `GoldAnalyticsClient` at their construction site in the app's `lifespan`. The two `dropDuplicatesWithinWatermark` transforms can only run on a streaming source, so they are exercised through a one-shot file-source stream rather than a static DataFrame.

---

## Roadmap — Phase 6: non-JVM compute

Swap the Spark batch layer for **Polars + DuckDB + `delta-rs`** while keeping the two contracts that matter unchanged: the Delta table schemas under `silver/` and `gold/`, and the Redis Lua upsert protocol. The point is a like-for-like comparison, not a rewrite.

- **Output parity tests.** Run both engines over the same Bronze input and assert the Gold tables are row-for-row identical, reusing the fixtures in `tests/` so the point-in-time window assertions apply to both implementations.
- **Benchmarks.** JVM vs non-JVM wall-clock and peak RSS for the full `make pipeline`, which matters here: the whole stack is sized for a 7.8 GiB WSL2 box, and the Spark driver alone claims 2 GB.
- **Keep Spark for streaming.** `dropDuplicatesWithinWatermark` and the sliding-window state store have no direct delta-rs equivalent, so the online path stays on Structured Streaming until it does.

Already queued from the current phase: a late-data sink (late rows are dropped silently today, and `contracts/schemas.json` still specifies a 20-minute watermark that no job implements), and a `cdc_timestamp` guard on the SCD2 merge so an out-of-order CDC replay cannot supersede a newer dimension version.

---

## License

MIT — see [LICENSE](LICENSE).
