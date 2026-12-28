# Transaction Data Platform

An end-to-end Data Engineering project that ingests synthetic credit-card
transaction data from batch files and a Kafka stream, cleans and models it
with dbt, orchestrates the pipeline with Airflow, and serves a star schema
for BI analytics in Metabase, an async FastAPI, and an XGBoost decline-risk
model. Built to practice the core skills of a Data Engineer: ingestion,
data modeling, data quality, orchestration, and testing.

> All data in this project is synthetic and generated for learning purposes.

## Architecture

```
CSV files ──► Python loader ──┐
                              ├──► bronze (raw, as-is, with lineage)
Kafka topic ──► consumer ─────┘        │
                                       ▼
                                 silver (dbt staging)
                                 ├─ stg_transactions (cleaned, deduplicated)
                                 ├─ stg_transactions_quarantine (rejected rows + reason)
                                 └─ stg_customers (all customer versions)
                                       │
                                       ▼
                                 gold (dbt marts, star schema)
                                 ├─ fact_transactions
                                 ├─ dim_customer (SCD Type 2)
                                 ├─ dim_merchant
                                 └─ dim_date
                                       │
                                       ▼
                                 Metabase dashboard
                                 FastAPI (/revenue/daily, /customers/{id}/summary)
                                 XGBoost decline-risk model (POST /score)

Airflow DAG `transaction_pipeline` (daily):
load_bronze ──► consume_stream ──► dbt_build
```

## Dashboard

![Transactions Overview dashboard](docs/dashboard.png)

Revenue by customer segment and merchant category, daily revenue trend,
and decline rate — all querying the gold layer.

## Key design decisions

- **Medallion architecture** (bronze / silver / gold). Bronze stores data
  exactly as it arrived, including broken rows. Nothing is fixed or
  rejected during ingestion.
- **Batch and streaming land in the same bronze table**, distinguished by
  `source_file` (`transactions_2026-12-01.csv` vs `kafka:transactions`),
  so downstream dbt models need no changes when a new source is added.
- **Idempotent loading.** Re-running the loader for the same file replaces
  that file's rows instead of duplicating them, so a failed run can be
  safely retried.
- **At-least-once streaming.** The Kafka consumer commits offsets manually
  after writing to PostgreSQL. A crash can redeliver an event; silver
  deduplication by `transaction_id` absorbs the duplicate.
- **Lineage.** Every raw row records its source and load timestamp.
- **Quarantine, not silent drops.** Invalid rows (missing customer,
  non-numeric or negative amount, unparseable timestamp, duplicate
  transaction ID) are routed to a quarantine table with a reason.
  Clean rows + quarantined rows always reconcile to the raw count.
- **SCD Type 2 customer dimension.** When a customer changes segment or
  city, history is preserved with `valid_from` / `valid_to` / `is_current`.
  The fact table joins each transaction to the customer version that was
  valid at transaction time (point-in-time join).
- **Data tests.** dbt tests cover uniqueness, not-null, accepted values,
  and referential integrity between the fact and its dimensions.
- **Orchestration.** A daily Airflow DAG runs the batch load, the stream
  consumer, and `dbt build` in dependency order, with per-task logs and
  run history in the Airflow UI.

## Tech stack

- Python 3.12 (ingestion, Kafka producer/consumer)
- PostgreSQL 16 (Docker)
- dbt Core 1.12 with dbt-postgres
- Redpanda (Kafka-compatible streaming)
- Apache Airflow (standalone, custom Docker image with dbt)
- Metabase (BI dashboard)
- FastAPI + uvicorn (async REST API)
- XGBoost + scikit-learn + pandas (decline-risk model)
- Docker Compose

## How to run

1. Start all services:

   ```bash
   docker compose up -d --build
   ```

2. Create the bronze tables and the Kafka topic:

   ```bash
   psql -h localhost -U nicole -d transactions -f sql/01_bronze.sql
   docker exec transaction-platform-redpanda rpk topic create transactions
   ```

3. Install Python dependencies and load the sample data:

   ```bash
   python -m venv .venv
   .venv/Scripts/python.exe -m pip install -r requirements.txt
   .venv/Scripts/python.exe src/load_bronze.py
   ```

4. Produce and consume a batch of streaming events:

   ```bash
   .venv/Scripts/python.exe src/produce_transactions.py
   .venv/Scripts/python.exe src/consume_transactions.py
   ```

5. Build and test the dbt models:

   ```bash
   .venv/Scripts/dbt.exe build --profiles-dir .
   ```

6. Open the UIs:
   - Airflow: http://localhost:8080 (trigger the `transaction_pipeline` DAG)
   - Metabase: http://localhost:3000 (connect to PostgreSQL host `postgres`,
     database `transactions`)

## Sample result

Revenue by customer segment, from the gold layer (batch data):

| segment  | transactions | total_amount |
|----------|-------------:|-------------:|
| standard |          132 |    60,569.23 |
| gold     |          106 |    50,925.62 |
| platinum |           62 |    30,311.58 |

After streaming ingestion the fact table holds 850 transactions
(300 batch + 550 streamed).

## Decline-risk model

A dbt feature table (`gold.transaction_features`) feeds an XGBoost
classifier that predicts transaction decline, served by the API at
`POST /score`. The synthetic stream generator plants a realistic signal:
decline probability rises with transaction amount. Training on the
streamed data only (the older batch data has random declines and dilutes
the signal) gives PR-AUC 0.425 against a 0.246 base rate on a held-out
test set. `customer_decline_rate` is deliberately excluded from the
features because it is computed over all transactions including the one
being predicted, which would leak the label.

## Roadmap

- [x] Stage 1 — Batch ingestion, medallion layers, star schema, data tests
- [x] Stage 2 — Streaming ingestion (Kafka/Redpanda), Airflow orchestration
- [x] Stage 3a — BI dashboard (Metabase)
- [x] Stage 3b — Async API (FastAPI), ML feature table and decline-risk model
- [ ] Monitoring: freshness and volume checks, runbook
- [ ] CI (GitHub Actions) and pytest
