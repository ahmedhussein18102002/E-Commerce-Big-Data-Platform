# E-Commerce Big Data Platform

A local, open-source data engineering project: ingest Olist e-commerce data in batches and synthetic clickstream events in real time, process them with Spark, and eventually build business dashboards with Superset. The repository follows a seven-phase build plan.

**Current scope: Phase 0 — infrastructure only.** No dataset, processing jobs, orchestration, dashboard, or business metrics are implemented yet. Phase 1 starts after the owner's approval and a successful infrastructure smoke check.

## Target architecture

```mermaid
flowchart LR
    O[Olist CSV files] --> B[Bronze]
    G[Python event generator] --> K[Kafka]
    K --> S[Spark Streaming]
    S --> B
    B --> C[Spark batch: clean]
    C --> Si[Silver]
    Si --> M[Spark batch: model]
    M --> Go[Gold]
    Go --> P[PostgreSQL warehouse]
    S --> P
    P --> D[Superset dashboards]
    A[Airflow] -. schedules .-> C
    A -. schedules .-> M
    subgraph SeaweedFS S3 data lake
      B
      Si
      Go
    end
```

Phase 0 runs only Kafka, SeaweedFS and PostgreSQL. The other boxes describe the intended design, not an already deployed pipeline.

## Prerequisites

- Docker Engine or Docker Desktop with Compose V2 supporting `up --wait`.
- GNU Make and Python 3.10+ (no third-party Python packages needed in Phase 0).
- About 16 GB host RAM recommended for the later complete project. The three services are limited to approximately 3.25 GiB combined, excluding Docker overhead and host memory.
- Windows: use Docker Desktop with WSL 2 integration and run the following commands inside a WSL Linux shell with Python and Make installed.
- Internet access on first start to pull the pinned images.

## Start and verify Phase 0

```sh
git clone https://github.com/ahmedhussein18102002/E-Commerce-Big-Data-Platform.git
cd E-Commerce-Big-Data-Platform
make smoke
```

This generates `.env` on first run, validates Compose configuration without printing secrets, starts the three services, waits up to 240 seconds for readiness and displays their status. The acceptance criterion is that the command exits successfully and **all three services are healthy**. The first image download may take several minutes.

| Service | Health check | Host endpoint | Container endpoint |
| --- | --- | --- | --- |
| Kafka | Broker API responds to topic listing | `localhost:9092` | `kafka:19092` |
| SeaweedFS | Authenticated S3 list of the lake bucket succeeds | `http://localhost:8333` | `http://seaweedfs:8333` |
| PostgreSQL | Authenticated TCP SQL query returns 1 | `localhost:5432` | `postgres:5432` |

All published ports bind to loopback, not all host interfaces. Adjust host ports in the generated `.env` if occupied. Containers communicate using service DNS names and internal ports.

### Useful commands

```sh
make test      # configuration-helper tests, no Docker required
make up        # start all services and wait for health
make batch-up  # start only SeaweedFS and PostgreSQL (does not stop a running Kafka)
make status    # container status
make logs      # service logs, Ctrl-C exits log following
make down      # stop containers, retain named volumes
```

The Kafka service has a `streaming` profile, so batch phases do not need to start it. Spark, Airflow and Superset will be added only in their respective phases.

## Credentials and persistence

`make env` creates a private local `.env` using random PostgreSQL and S3 credentials and a Kafka KRaft cluster ID; repeated calls preserve the exact existing file. `.env.example` contains placeholders only. Git ignores real configuration and local datasets. Do not commit `.env` or print its contents in logs.

The Phase 0 environment is for trusted local development only. Kafka uses plaintext on its isolated Compose network and loopback host port, not SASL/TLS. S3 requests use AWS Signature Version 4 keys and PostgreSQL uses its configured password. SeaweedFS's management interfaces are not published, and unauthenticated Admin/WebDAV are restricted to loopback inside the container. There is no application-user login or JWT in this phase.

Named volumes preserve all service data across normal restarts. Keep the Kafka cluster ID stable while its volume exists. PostgreSQL initialization credentials are applied when a new database volume is created; changing the password in `.env` later does not update an existing database role. Rotate credentials explicitly rather than deleting storage.

## Version choices

The project uses pinned releases, not floating image tags.

| Component | Phase 0 pin |
| --- | --- |
| Kafka | `apache/kafka:4.1.2` (KRaft, one node; JVM image uses Java 21) |
| Object storage | `chrislusf/seaweedfs:4.58` (mini, single data directory, S3 enabled) |
| Warehouse | `postgres:17.12-bookworm` |
| Local helper | Python 3.10+ standard library; developed with Python 3.12 |

Compatibility baseline for the future Spark phases: **PySpark 4.1.2**, **Java 21**, **Python 3.12**, **Scala 2.13**, and `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2`. Spark 4.1.2 documents Java 17/21 and Python 3.10+ and its Structured Streaming guide supplies the matching connector coordinate. Spark-to-Kafka, S3A and JDBC integration are not installed or runtime-tested yet; their complete dependency pins will be selected and verified in the applicable phase.

Official references checked:
- [Apache Kafka 4.1 Docker guide](https://kafka.apache.org/41/getting-started/docker/) and [single-node KRaft example](https://github.com/apache/kafka/blob/4.1.2/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)
- [SeaweedFS 4.58 release](https://github.com/seaweedfs/seaweedfs/releases/tag/4.58) and [release documentation](https://github.com/seaweedfs/seaweedfs/blob/4.58/README.md)
- [PostgreSQL release notes](https://www.postgresql.org/docs/release/) and [official image versions](https://github.com/docker-library/official-images/blob/master/library/postgres)
- [Spark 4.1.2 compatibility](https://spark.apache.org/docs/4.1.2/) and [Structured Streaming Kafka connector](https://spark.apache.org/docs/4.1.2/structured-streaming-kafka-integration.html)
- [Compose wait semantics](https://docs.docker.com/reference/cli/docker/compose/up/)

## Repository layout

```text
docker-compose.yml   # core infrastructure
Makefile             # lifecycle and verification commands
.env.example         # sample settings without credentials
generator/           # Phase 3 event producer
spark/               # Phases 1–3 processing jobs
airflow/dags/        # Phase 4 orchestrator
warehouse/           # Phase 2 SQL schema
dashboard/           # Phase 5 Superset export
data/                # local Olist files; ignored by Git
scripts/             # local setup helper
tests/               # tests
.github/workflows/   # narrow Phase 0 smoke workflow
```

## Roadmap and phase gates

| Phase | Work | Acceptance |
| --- | --- | --- |
| 0 | Infrastructure | Kafka, SeaweedFS, PostgreSQL all healthy |
| 1 | Batch ingestion | Bronze counts match Olist CSVs |
| 2 | Cleaning and modelling | Warehouse revenue matches source calculation; rerun does not duplicate rows |
| 3 | Streaming | Summaries update within one minute; replay/restart safe |
| 4 | Orchestration | Full DAG succeeds; deliberately invalid data fails quality check |
| 5 | Dashboards | Four business questions answered from real data |
| 6 | Polish | Fresh clone follows README; full tests and CI |

The Phase 0 GitHub Actions workflow is a limited early check of infrastructure readiness; the full project CI remains Phase 6. Stop at each gate and obtain approval before implementing the next phase.
