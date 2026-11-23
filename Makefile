# Phase 1 ingest substrate. `make up` then `make register-cdc` then `make produce`.

COMPOSE := docker compose
CONNECT := http://localhost:8083
KAFKA   := /opt/kafka/bin

.PHONY: up register-cdc produce down ps logs topics cdc-status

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

## Stream order lifecycle + dasher telemetry at ~5 events/sec. Ctrl-C to stop.
produce:
	uv run producers/stream_simulator.py

## Tear down containers and volumes.
down:
	$(COMPOSE) --profile init down -v --remove-orphans

# --- diagnostics ---

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=80

topics:
	@$(COMPOSE) exec -T kafka $(KAFKA)/kafka-topics.sh --bootstrap-server localhost:9092 --list

cdc-status:
	@curl -sS $(CONNECT)/connectors/marketplace-ops-connector/status | python3 -m json.tool
