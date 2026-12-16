.DEFAULT_GOAL := help
PYTHON ?= python3
COMPOSE := docker compose --profile streaming
WAIT_SECONDS ?= 240

.PHONY: help env check-docker config up batch-up status smoke logs down test

help:
	@printf '%s\n' 'make up       Start all three services and wait for health checks' \
	  'make smoke    Start and display health status (Phase 0 acceptance check)' \
	  'make batch-up Start only SeaweedFS and PostgreSQL' \
	  'make status   Show service status' \
	  'make logs     Follow container logs (Ctrl-C to stop)' \
	  'make down     Stop services, keeping stored data' \
	  'make test     Run local configuration-helper tests' \
	  'make env      Generate local .env once; never overwrite it'

env:
	@$(PYTHON) scripts/init_env.py

check-docker:
	@docker compose version >/dev/null 2>&1 || { printf '%s\n' 'Docker Compose V2 is required. Install/start Docker Desktop or Docker Engine.' >&2; exit 1; }

config: check-docker env
	@$(COMPOSE) config --quiet

up: config
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_SECONDS) kafka seaweedfs postgres

batch-up: config
	docker compose up --detach --wait --wait-timeout $(WAIT_SECONDS) seaweedfs postgres

smoke: up
	$(COMPOSE) ps

status: config
	$(COMPOSE) ps

logs: config
	$(COMPOSE) logs --follow

down: config
	$(COMPOSE) down

test:
	$(PYTHON) -m unittest discover -s tests -p 'test_*.py' -v
