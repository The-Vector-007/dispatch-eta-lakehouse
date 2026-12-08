# Phase 1 ingest substrate. `make up` then `make register-cdc` then `make produce`.

COMPOSE := docker compose
CONNECT := http://localhost:8083
KAFKA   := /opt/kafka/bin

.PHONY: up register-cdc produce down ps logs topics cdc-status sql sql-ui test

## Bring the stack up and block until every service reports healthy.
up:
	$(COMPOSE) up -d --wait
	$(COMPOSE) run --rm s3-init
	@echo "stack up. next: make register-cdc"

## Register the Debezium Postgres connector (idempotent: 409 means already present).
register-cdc:
	@curl -sS -o /dev/null -w "HTTP %{http_code}\\n" -X POST \
		-H "Content-Type: application/json" \
		--data @infra/debezium/register-connector.json \
		$(CONNECT)/connectors
	@sleep 3
	@$(MAKE) --no-print-directory cdc-status

ORDERS ?= 400
SIM_HOURS ?= 4
SPEED ?= 1
ORDERS_PER_MIN ?= 4
HEARTBEAT_SECS ?= 15

.PHONY: backfill produce

# One-shot historical backfill ([now - SIM_HOURS, now]) for Bronze -> Silver -> Gold -> ML training
backfill:
	uv run producers/stream_simulator.py \
		--mode backfill \
		--orders $(ORDERS) \
		--sim-hours $(SIM_HOURS) \
		--seed $$(date +%s)

# Continuous real-time stream starting at now (watermark-safe right after backfill)
# Accelerate clock for live demos: make produce SPEED=30
produce:
	uv run producers/stream_simulator.py \
		--mode live \
		--speed $(SPEED) \
		--orders-per-min $(ORDERS_PER_MIN) \
		--heartbeat-secs $(HEARTBEAT_SECS) \
		--seed $$(date +%s)

## Tear down containers and volumes.
down:
	$(COMPOSE) --profile init down -v --remove-orphans

## DuckDB REPL with the delta extension and SeaweedFS secret already configured.
sql:
	uv run python -i -c "from engines.duckdb.session import get_duckdb_connection, scan; con = get_duckdb_connection(); print('views: ' + ', '.join(r[0] for r in con.execute(\"SELECT table_schema||'.'||table_name FROM information_schema.tables WHERE table_type='VIEW' ORDER BY 1\").fetchall()))"

## DuckDB browser UI, wired to the lakehouse. Open the printed URL on the host.
sql-ui:
	uv run python -m engines.duckdb.ui

## Offline unit tests. Needs no Kafka, Postgres, SeaweedFS or Redis.
test:
	uv run pytest -v

# --- batch pipeline ---

.PHONY: silver-dims online-features pipeline reset-events

## Build the CDC dimensions (silver/dim_*) from the Debezium topics. Exits on its own:
## every query uses trigger(availableNow=True). Run once after `make register-cdc`,
## and again whenever Postgres reference data changes. Not part of `make pipeline`,
## which replays events only.
silver-dims:
	uv run python -m engines.spark.jobs.silver_dims

## Stream the Redis online feature store (feature:zone:*, feature:dasher:*).
## Runs CONTINUOUSLY on a 10-second processing-time trigger -- ctrl-c to stop.
## Pair it with `make produce` to keep the 30-minute feature TTLs warm.
online-features:
	uv run python -m engines.spark.jobs.online_features

## Rebuild everything downstream of Kafka: Bronze -> Silver facts -> Gold -> model.
## Every job terminates on its own -- bronze_ingest and silver_facts use
## trigger(availableNow=True) then awaitTermination() and spark.stop(), and gold is plain
## batch -- so no --once flag is needed and make advances only on a zero exit.
## Dimensions are not in this chain on purpose: silver/dim_* comes from Debezium, so its
## lifecycle is `make register-cdc` + jobs.silver_dims, not an event replay.
pipeline:
	uv run python -m engines.spark.jobs.bronze_ingest
	uv run python -m engines.spark.jobs.silver_facts
	uv run python -m engines.spark.jobs.gold
	uv run python -m ml.train_eta
	@echo "pipeline complete. model artifacts in ml/artifacts/"

## Destructive: wipe event Bronze/Silver-fact/Gold tables and the event checkpoints,
## recreate the two event topics at 3 partitions, and flush Redis. CDC dimensions in
## silver/dim_* are preserved. Run `uv run python scripts/reset_events.py` with no flags
## first to see the plan without changing anything.
reset-events:
	uv run python scripts/reset_events.py --yes

# --- diagnostics ---

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=80

topics:
	@$(COMPOSE) exec -T kafka $(KAFKA)/kafka-topics.sh --bootstrap-server localhost:9092 --list

cdc-status:
	@curl -sS $(CONNECT)/connectors/marketplace-ops-connector/status | python3 -m json.tool

# -- FAST API --

.PHONY: serve

serve:
	uv run uvicorn serving.app:app --host 0.0.0.0 --port 8000 --reload

# -- STREAMLIT DASHBOARD --
.PHONY: dashboard

dashboard:
	uv run streamlit run serving/dashboard.py --server.port 8501
