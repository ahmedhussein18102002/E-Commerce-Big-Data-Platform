.DEFAULT_GOAL := help
PYTHON ?= python3
COMPOSE := docker compose --profile streaming --profile jobs --profile live --profile orchestration --profile dashboard
WAIT_SECONDS ?= 420
RUN_ID ?= acceptance-1

.PHONY: help env check-docker config up batch-up smoke build fetch-data ingest model quality batch demo topic stream-consumer-up stream-up stream-stop stream-check stream-replay airflow-up airflow-test dashboard-up dashboard-export status logs down test test-spark test-warehouse negative-test integration

help:
	@printf '%s\n' 'make smoke           Phase 0: core services and health status' \
	  'make fetch-data      Download original Olist archive if Kaggle permits' \
	  'make ingest          Phase 1: verify and ingest all nine Olist CSVs' \
	  'make batch           Phases 1–2: ingest, transform, load, verify' \
	  'make demo            Run batch with the tiny SYNTHETIC fixture (replaces batch analytics)' \
	  'make stream-up       Phase 3: start the consumer and synthetic producer' \
	  'make stream-stop     Stop live services without deleting checkpoints' \
	  'make airflow-up      Phase 4: initialize Airflow and daily DAG' \
	  'make dashboard-up    Phase 5: start Superset and import five charts' \
	  'make test            Phase 6: dependency-free unit tests' \
	  'make test-spark      Real Spark transformation and Parquet tests in Docker' \
	  'make integration     Disposable fixture checks: batch, rerun, negative, stream replay' \
	  'make down            Stop all services, keeping stored data'

env:
	@$(PYTHON) scripts/init_env.py

check-docker:
	@docker compose version >/dev/null 2>&1 || { printf '%s\n' 'Docker Compose V2 is required. Install/start Docker Desktop or Docker Engine.' >&2; exit 1; }

config: check-docker env
	@$(COMPOSE) config --quiet

up: config
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_SECONDS) kafka seaweedfs postgres

batch-up: config
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_SECONDS) seaweedfs postgres

smoke: up
	$(COMPOSE) ps kafka seaweedfs postgres

build: config
	$(COMPOSE) build pipeline

fetch-data:
	$(PYTHON) -m scripts.fetch_olist --download

ingest: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m spark.batch ingest

model: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m spark.batch model

quality: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m spark.batch quality

batch: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m spark.batch all

demo:
	$(PYTHON) -m scripts.demo_data
	OLIST_DATA_DIR=./data/demo $(MAKE) batch

topic: up build
	$(COMPOSE) run --rm --no-deps pipeline python -m scripts.topic

stream-consumer-up: topic
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_SECONDS) stream

stream-up: stream-consumer-up
	$(COMPOSE) up --detach producer

stream-stop: config
	$(COMPOSE) stop producer stream

stream-check: stream-consumer-up
	$(COMPOSE) run --rm --no-deps pipeline python -m scripts.stream_acceptance emit-check --run-id "$(RUN_ID)"

stream-replay: config
	$(COMPOSE) restart stream
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_SECONDS) stream
	$(COMPOSE) run --rm --no-deps pipeline python -m scripts.stream_acceptance replay-check --run-id "$(RUN_ID)"

airflow-up: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m scripts.provision_airflow
	$(COMPOSE) up --build --detach --wait --wait-timeout $(WAIT_SECONDS) airflow

airflow-test: airflow-up
	$(COMPOSE) exec -T airflow airflow dags list-import-errors
	$(COMPOSE) exec -T airflow airflow dags test olist_daily 2026-01-01T00:00:00+00:00

dashboard-up: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m warehouse.load
	$(COMPOSE) up --build --detach --wait --wait-timeout $(WAIT_SECONDS) superset

dashboard-export:
	$(PYTHON) -m dashboard.bundle

status: config
	$(COMPOSE) ps

logs: config
	$(COMPOSE) logs --follow

down: config
	$(COMPOSE) down

test:
	$(PYTHON) -m unittest discover -s tests -p 'test_*.py' -v

test-spark: build
	$(COMPOSE) run --rm --no-deps pipeline python -m unittest tests.spark_checks -v

# This test writes fixture tables; run it on the disposable test project.
test-warehouse: batch-up build
	$(COMPOSE) run --rm --no-deps pipeline python -m unittest tests.warehouse_checks -v

negative-test: build
	$(COMPOSE) run --rm --no-deps pipeline python -m unittest tests.spark_checks.SparkChecks.test_negative_amount_rejected -v

# Run only on a disposable Compose project. Synthetic data replaces batch analytics.
integration:
	$(PYTHON) -m scripts.demo_data
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) batch
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) batch
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) negative-test
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) test-warehouse
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) stream-check RUN_ID="$(RUN_ID)"
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) stream-replay RUN_ID="$(RUN_ID)"
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) stream-stop
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) airflow-test
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) dashboard-up
	COMPOSE_PROJECT_NAME=ecommerce-integration OLIST_DATA_DIR=./data/demo $(MAKE) status
