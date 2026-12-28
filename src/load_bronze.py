"""Load raw CSV files into the bronze layer, exactly as they arrived.

Bronze rule: no cleaning, no fixing, no rejecting.
Even the broken rows go in as-is. Cleaning happens later, in silver.
"""

import csv
from pathlib import Path
import os
import psycopg2

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

CONNECTION = dict(
    host=os.environ.get("DB_HOST", "localhost"),
    port=5432,
    dbname="transactions",
    user="nicole",
    password="local_dev_only",
)


def load_csv(cursor, file_name, table, columns):
    path = DATA_DIR / file_name
    with path.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    placeholders = ", ".join(["%s"] * (len(columns) + 1))
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}, source_file) "
        f"VALUES ({placeholders})"
    )
    values = [
        tuple(row[column] for column in columns) + (file_name,)
        for row in rows
    ]
    cursor.execute(
    f"DELETE FROM {table} WHERE source_file = %s", (file_name,)
    )
    cursor.executemany(sql, values)
    print(f"{file_name}: loaded {len(rows)} rows into {table}")


def main():
    with psycopg2.connect(**CONNECTION) as conn:
        with conn.cursor() as cursor:
            load_csv(
                cursor,
                "transactions_2026-12-01.csv",
                "bronze.raw_transactions",
                [
                    "transaction_id", "customer_id", "merchant_id",
                    "merchant_name", "category", "amount", "currency",
                    "transaction_ts", "status",
                ],
            )
            load_csv(
                cursor,
                "customers.csv",
                "bronze.raw_customers",
                ["customer_id", "full_name", "city", "segment", "updated_at"],
            )
    print("Done.")


if __name__ == "__main__":
    main()