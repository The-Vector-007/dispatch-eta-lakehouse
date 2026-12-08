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
