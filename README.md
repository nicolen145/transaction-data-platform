# Transaction Data Platform

An end-to-end Data Engineering project that ingests synthetic credit-card
transaction data, cleans and models it with dbt, and serves a star schema
for analytics. Built to practice the core skills of a Data Engineer:
ingestion, data modeling, data quality, and testing.

> All data in this project is synthetic and generated for learning purposes.

## Architecture

```
CSV files ──► Python loader ──► bronze (raw, as-is)
                                    │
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
```

## Key design decisions

- **Medallion architecture** (bronze / silver / gold). Bronze stores data
  exactly as it arrived, including broken rows. Nothing is fixed or
  rejected during ingestion.
- **Idempotent loading.** Re-running the loader for the same file replaces
  that file's rows instead of duplicating them, so a failed run can be
  safely retried.
- **Lineage.** Every raw row records its source file and load timestamp.
- **Quarantine, not silent drops.** Invalid rows (missing customer,
  non-numeric or negative amount, unparseable timestamp, duplicate
  transaction ID) are routed to a quarantine table with a reason.
  Clean rows + quarantined rows always reconcile to the raw count.
- **Deduplication by business key.** Transactions are deduplicated by
  `transaction_id` using `ROW_NUMBER()`, keeping the latest load.
- **SCD Type 2 customer dimension.** When a customer changes segment or
  city, history is preserved with `valid_from` / `valid_to` / `is_current`.
  The fact table joins each transaction to the customer version that was
  valid at transaction time (point-in-time join).
- **Data tests.** dbt tests cover uniqueness, not-null, accepted values,
  and referential integrity between the fact and its dimensions.

## Tech stack

- Python 3.12 (ingestion)
- PostgreSQL 16 (Docker)
- dbt Core 1.12 with dbt-postgres
- Docker Compose

## How to run

1. Start the database:

   ```bash
   docker compose up -d
   ```

2. Create the bronze tables:

   ```bash
   psql -h localhost -U nicole -d transactions -f sql/01_bronze.sql
   ```

3. Install Python dependencies and load the sample data:

   ```bash
   python -m venv .venv
   .venv/Scripts/python.exe -m pip install -r requirements.txt
   .venv/Scripts/python.exe src/load_bronze.py
   ```

4. Build and test the dbt models:

   ```bash
   .venv/Scripts/dbt.exe build --profiles-dir .
   ```

## Sample result

Revenue by customer segment, from the gold layer:

| segment  | transactions | total_amount |
|----------|-------------:|-------------:|
| standard |          132 |    60,569.23 |
| gold     |          106 |    50,925.62 |
| platinum |           62 |    30,311.58 |

## Roadmap

- [x] Stage 1 — Batch ingestion, medallion layers, star schema, data tests
- [ ] Stage 2 — Streaming ingestion (Kafka/Redpanda), Airflow orchestration,
      monitoring and data freshness checks
- [ ] Stage 3 — BI dashboard (Metabase), async API (FastAPI),
      ML feature table and fraud model
