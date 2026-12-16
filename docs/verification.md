# Verification report

Executed during implementation on 16 December 2026. These are observed outputs, not simulated success statuses.

## Passed

- Resolved all exact Python package pins in `requirements.txt` in a Python 3.12 virtual environment; `pip check` reported no broken requirements.
- `make test`: 16 tests passed.
- Real PySpark 4.1.2 + Java 21 local integration suite: three tests passed. The nine tiny synthetic CSV files were written as actual Parquet, read back with Spark, and reconciled. Negative prices and duplicate customer keys each caused validation to fail as expected.
- Downloaded the original Olist archive from the public Kaggle endpoint; all nine files parsed. Ran the real Spark ingestion and modelling code with a temporary filesystem-backed lake (not SeaweedFS).
- Extracted and ran native **PostgreSQL 17.12** in an isolated temporary test directory. Loaded the original Olist facts/dimensions, verified the independent totals and loaded them again. Counts/revenue were unchanged. Verified the dashboard reader does not have INSERT permission.
- Exercised the actual Spark streaming microbatch callback with Kafka-shaped test rows, real PostgreSQL and filesystem-backed Parquet storage. A malformed record was quarantined, replaying the same offset range reused the bronze object, duplicate producer IDs at later offsets did not duplicate SQL rows, and the SQL minute summary and funnel reconciled.
- Installed Airflow 3.1.8 using its official Python constraints; its native DagBag parsed the daily DAG with no import errors and confirmed the ingest → model → quality task dependencies.

### Original Olist row counts

| CSV | Bronze Parquet rows |
| --- | ---: |
| category translation | 71 |
| customers | 99,441 |
| geolocation | 1,000,163 |
| order items | 112,650 |
| orders | 99,441 |
| payments | 103,886 |
| products | 32,951 |
| reviews | 99,224 |
| sellers | 3,095 |

### Observed Spark/SQL output

```text
silver dim_customer 99441
silver dim_product 32951
silver orders 99441
silver items 112650
gold fact_order_item 110197
gold fact_order 96478
gold daily_sales 55877
gold customer_rfm 93358
Warehouse verified: 96478 delivered orders, 110197 items, BRL 13221498.11 merchandise revenue.
Warehouse verified: 96478 delivered orders, 110197 items, BRL 13221498.11 merchandise revenue.
Dashboard role write permission False
PASS: actual PostgreSQL deduplication + summary + funnel; six unique valid events, replay and duplicates suppressed
```

Revenue refers to delivered merchandise item price in BRL (excluding freight/cancelled orders), not total historical payments. These are real Olist results from the downloaded source, not generated demo numbers.

- Initialized a real Superset 6.0.0 metadata database, created the admin, and used its native CLI to import the generated dashboard bundle. The database confirmed one published dashboard, five charts, and five datasets. The test used a placeholder analytics connection, so it verified metadata import rather than live queries or rendering. Added the missing Rich CLI dependency explicitly in the image.

## Remaining runtime checks

- The workspace has no Docker daemon or Docker CLI; `make smoke` reports that Compose V2 is required. Compose YAML was parsed and inspected for profile, memory, health-check, port and volume configuration.
- Native SeaweedFS 4.58's verified release binary was downloaded, but the sandbox prohibits its required Unix sockets. The Spark lake tests used a temporary filesystem test double instead of a live S3 server. A native Kafka archive download timed out.
- Live Kafka-to-Spark transport, actual checkpoint restart with the broker, and latency on the complete Docker stack are not demonstrated by the callback replay test. Run `make integration` on a Docker machine to exercise the real services.
- The Superset asset format and references are unit-tested and the native dashboard import passed. Dashboard live queries/visual rendering and live Airflow orchestration need the Compose runtime. No screenshot is presented as evidence of a UI that was not observed.
- The earlier GitHub-hosted Actions job was unable to start due to an account billing issue. The updated CI workflow will perform the real service checks once GitHub Actions can run.

On a fresh Docker machine, run the commands in README. Do not mark the remaining end-to-end checks passed until their output confirms success.
