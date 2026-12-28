-- Bronze layer: raw data, exactly as it arrived.
-- Every column is TEXT on purpose: bronze never rejects or fixes anything.
-- Cleaning happens later, in the silver layer.

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.raw_transactions (
    transaction_id  TEXT,
    customer_id     TEXT,
    merchant_id     TEXT,
    merchant_name   TEXT,
    category        TEXT,
    amount          TEXT,
    currency        TEXT,
    transaction_ts  TEXT,
    status          TEXT,
    source_file     TEXT,
    loaded_at       TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS bronze.raw_customers (
    customer_id  TEXT,
    full_name    TEXT,
    city         TEXT,
    segment      TEXT,
    updated_at   TEXT,
    source_file  TEXT,
    loaded_at    TIMESTAMPTZ DEFAULT now()
);
