# E-Commerce Big Data Platform

An end-to-end, local-first data engineering portfolio project. It combines the historical [Olist Brazilian E-commerce public dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) with a synthetic e-commerce clickstream. All seven planned phases (0–6) are implemented in code; see the verification section for what has and has not been run.

## Architecture

```mermaid
flowchart LR
    O[Olist CSVs] --> I[PySpark ingestion]
    I --> B[(SeaweedFS bronze Parquet)]
    G[Python synthetic clickstream] --> K[Kafka KRaft]
    K --> S[PySpark Structured Streaming]
    S --> B
    B --> C[PySpark cleaning and modelling]
    C --> Si[(Silver Parquet)]
    Si --> Go[(Gold Parquet)]
    Go --> P[(PostgreSQL analytics)]
    S --> P
    P --> D[Superset analytics dashboard]
    A[Airflow daily DAG] -. schedules .-> I
    A -. schedules .-> C
```

- **Bronze:** all nine CSVs as raw-string Parquet snapshots, plus immutable Kafka offset-range Parquet objects.
- **Silver:** typed customers, products, orders and items; missing categories become `unknown`.
- **Gold:** delivered order and item facts, daily category/region revenue, customer RFM.
- **Warehouse:** PostgreSQL star-style tables with primary/foreign keys and analytical views; live per-product/minute summary.
- **Orchestration:** Airflow runs ingest → model → quality daily at 02:00 UTC (unpause to enable scheduling).
- **Dashboard:** Superset imports five chart definitions automatically; the live charts refresh every 30 seconds.

## Start here

Requirements: Docker Desktop/Engine with Docker Compose V2 (`up --wait`), GNU Make, and Python 3.10+. Use Linux/macOS or WSL 2 on Windows. The steady-state memory limits total about 12.5 GiB when every service runs (excluding Docker overhead). On a 16 GB computer, run batch, streaming, orchestration and dashboard only as needed. First builds download Spark and other large images.

```bash
git clone https://github.com/ahmedhussein18102002/E-Commerce-Big-Data-Platform.git
cd E-Commerce-Big-Data-Platform
make env
make smoke
make test
```

`make env` creates private random credentials in ignored `.env`. On an existing Phase 0 clone it adds missing later-phase settings without replacing old values or volumes. `make smoke` waits for Kafka, SeaweedFS and PostgreSQL to report healthy.

### Choose a dataset

**Real data:** download the ZIP from [Olist on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle may require sign-in or acceptance of its dataset terms). The source is CC BY-NC-SA 4.0; use it for this non-commercial learning project and respect its terms. Extract all nine CSVs with:

```bash
python3 -m scripts.fetch_olist /path/to/downloaded/archive.zip
make batch
```

Alternatively run `make fetch-data` to try the official public download endpoint automatically, then `make batch`. If it fails because Kaggle requires authentication, use the manual download above. Or place the CSVs directly under `data/olist/`. `OLIST_DATA_DIR` in `.env` is the customizable **host** directory mounted read-only as `/data/olist`. The dataset itself is not redistributed or committed.

**Quick synthetic demo:** no Kaggle login or dataset download needed.

```bash
make demo
OLIST_DATA_DIR=./data/demo make stream-up
OLIST_DATA_DIR=./data/demo make dashboard-up
```

The generated demo has four orders (three delivered), four delivered item lines, **BRL 250.00** delivered merchandise revenue and one repeat customer. It is synthetic, not a measurement of Olist. Both `make demo` and `make batch` replace the current workspace's batch analytics snapshot; use only the desired input dataset.

## Phase-by-phase commands

| Phase | Command | Acceptance criterion |
| --- | --- | --- |
| 0 Infrastructure | `make smoke` | Three core services healthy |
| 1 Bronze | `make ingest` | Stored Parquet counts match CSV record counts for nine sources |
| 2 Silver, gold, SQL | `make model`, `make quality` | Independent CSV revenue & order/item counts reconcile to warehouse; rerunning leaves same counts |
| 3 Live | `make stream-up` | Generator creates Kafka events and the consumer updates live SQL within one minute |
| 4 Airflow | `make airflow-up` | Run `olist_daily`; all three tasks succeed for valid data, invalid data fails the model/quality gate |
| 5 Superset | `make dashboard-up` | Open the prebuilt dashboard, confirm charts query actual warehouse data |
| 6 CI & polish | `make test`, `make test-spark`, `make integration` | Unit, real Spark, disposable stack and restart/replay checks succeed |

`make batch` runs Phases 1–2 and data quality sequentially. To run the DAG directly against the demo: `OLIST_DATA_DIR=./data/demo make airflow-test`. For the full disposable fixture acceptance test, first stop the regular stack (`make down`), then `make integration RUN_ID=local-1`. This uses an isolated Compose project named `ecommerce-integration` but shares host port numbers. It builds all later services and leaves them available for inspection. Tear down only that project with `COMPOSE_PROJECT_NAME=ecommerce-integration make down`. Use a new run ID on repeat tests; preserve volumes for persistence checks.

### Service endpoints

| Service | Local URL / address | Inside Compose |
| --- | --- | --- |
| Kafka | localhost:9092 | kafka:19092 |
| SeaweedFS S3 | http://localhost:8333 | http://seaweedfs:8333 |
| PostgreSQL | localhost:5432 | postgres:5432 |
| Airflow | http://localhost:8080 | airflow:8080 |
| Superset | http://localhost:8088 | superset:8088 |

Ports bind to loopback. Change host port settings in `.env` if needed. Airflow and Superset both use username `admin`; their separate passwords are `AIRFLOW_ADMIN_PASSWORD` and `SUPERSET_ADMIN_PASSWORD` in your private `.env`. Do not paste these values into GitHub issues or logs.

## Dashboard and business metrics

After `make batch` and `make dashboard-up`, open **http://localhost:8088/superset/dashboard/ecommerce-analytics/**. To populate the live charts, run `make stream-up`; clickstream data is intentionally synthetic and does not change historical sales figures.

| Chart | Exact meaning |
| --- | --- |
| Daily merchandise revenue | Sum of delivered order-item price (BRL), excludes freight, cancellation and payment installments |
| Revenue / orders / AOV | Per order date, product category and customer's Brazilian state; distinct order IDs within each group; AOV = group revenue ÷ distinct group orders |
| Funnel | Distinct synthetic sessions over the previous 24h, nested View → Add to cart → Purchase; stage drop-off from prior stage |
| Popular products | Views, carts and purchases over the previous 5 minutes; sorted by purchases |
| Repeat customers | Customer unique ID, recency in days, order frequency and BRL monetary value; repeat = frequency > 1 |

Historical recency is relative to the day after the last delivered order in the input, not today's date. Do not sum category-level distinct order counts across categories; an order can contain several categories. Superset's detailed sales dataset includes correct dynamic distinct-order and AOV metrics for alternate rollups. The native import assets live under `dashboard/export/`; `make dashboard-export` creates `data/dashboard_export.zip` with a placeholder reader password. The container builds a private credential-injected ZIP in a temporary file and imports it; credentials never enter Git.

## Replay, persistence, and quality

- CSV fingerprints identify immutable snapshots. A completed ingest publishes a manifest only after every stored row count matches, and curated Parquet is written at stable keys. Previously completed snapshots remain in the lake for reproducibility.
- PostgreSQL replaces dimensions, facts and summaries together in one transaction guarded by an advisory lock. Validation runs before commit; an error rolls back to the prior warehouse snapshot. Gold and bronze manifest pointers are checked by the quality gate. S3 and SQL do not have a distributed transaction; retry a failed phase to reconcile pointers.
- Spark checks duplicate primary keys, orphan references, null required values, nonpositive item IDs and negative/invalid prices or freight. Independently computed decimal CSV totals guard against accidental revenue inflation.
- Structured Streaming checkpoints persist in `stream-checkpoints`. Each microbatch stores Parquet at a deterministic Kafka-offset-range key and inserts event UUID/offset-unique records in SQL. If a callback is replayed after a failure, the same object and SQL keys are reused; the minute summary is recomputed from deduplicated records. Invalid incoming JSON is retained in bronze with a validity flag, not added to the warehouse.
- Kafka and its checkpoint volumes must remain together. A destructive reset/recreated topic is not a normal restart; do not remove volumes if you need replay guarantees.
- Normal `make down` preserves data. To free memory, `make stream-stop` stops only consumer and producer. Use `make status` and `make logs` to investigate problems. Avoid printing full Compose config because it resolves secret values.

## Security and development scope

This is not a production deployment. Kafka is plaintext on an isolated local network; S3 uses signature-v4 credentials; PostgreSQL has a local password, and Superset uses a separately provisioned read-only `dashboard_reader` role. Airflow gets its own PostgreSQL metadata database/login; Superset metadata has a private SQLite volume and random secret key. No public ports or guest dashboards; no real credentials in Git. Keep Docker, generated passwords and volumes private. Changing existing passwords requires explicit service-side rotation (changing .env alone may not update stored credentials).

## Version pins

| Component | Version |
| --- | --- |
| Kafka | apache/kafka:4.1.2 |
| Object store | chrislusf/seaweedfs:4.58 |
| PostgreSQL | postgres:17.12-bookworm |
| Pipeline | Python 3.12.16, Temurin Java 21.0.13.1+2, PySpark 4.1.2 |
| Kafka connector | org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2 |
| Airflow | apache/airflow:3.1.8-python3.12 |
| Superset | apache/superset:6.0.0; psycopg2-binary 2.9.11 |

Pipeline Python packages and their necessary transitive dependencies are pinned in `requirements.txt`. Spark resolves the exact matching Kafka connector and its transitive Maven dependencies on first streaming startup. The official base-image contents and Maven resolution must be runtime verified on a machine with Docker/internet.

Official docs:
- [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/), [SeaweedFS 4.58](https://github.com/seaweedfs/seaweedfs/releases/tag/4.58), [PostgreSQL](https://www.postgresql.org/docs/)
- [Spark 4.1.2 runtime](https://spark.apache.org/docs/4.1.2/), [Kafka structured streaming](https://spark.apache.org/docs/4.1.2/structured-streaming-kafka-integration.html)
- [Airflow 3.1.8 Task SDK](https://airflow.apache.org/docs/apache-airflow/3.1.8/), [Simple auth manager](https://airflow.apache.org/docs/apache-airflow/3.1.8/core-concepts/auth-manager/simple/index.html)
- [Superset 6.0 configuration](https://superset.apache.org/user-docs/6.0.0/configuration/configuring-superset/), [Superset Docker builds](https://superset.apache.org/docs/6.0.0/installation/docker-builds/)
- [Compose wait semantics](https://docs.docker.com/reference/cli/docker/compose/up/)

## Repository

```text
docker-compose.yml / Dockerfile / Makefile
requirements.txt / .env.example
pipeline/                shared catalog, Spark and S3/Postgres clients
spark/                   ingest, model, quality, Structured Streaming
generator/               synthetic session generation and Kafka producer
warehouse/               schema, analytical views, transactional SQL load
airflow/                 standalone Dockerfile, credentials, daily DAG
dashboard/               native export, five charts, Superset bootstrap
scripts/                 fixture/download, provisioning, replay checks
tests/                   unit tests and real Spark checks
.github/workflows/       CI with disposable Docker integration
docs/                    verification notes
data/                    ignored local source data and exports
```

## Verification

See [verification notes](docs/verification.md) for the executed checks, output and remaining service-level checks. The original Phase 0 hosted Actions run was blocked by an account billing issue. A dashboard screenshot is intentionally omitted until the actual UI can be started and populated (no mock screenshot presented as a real result).
