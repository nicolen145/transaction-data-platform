"""Consume transaction events from Kafka into the bronze layer.

Events land in the same raw table as batch files, tagged with
source_file='kafka:transactions', so the existing dbt models
clean and model them with no changes.
"""

import json
import os
import psycopg2
from confluent_kafka import Consumer

CONNECTION = dict(
    host=os.environ.get("DB_HOST", "localhost"),
    port=5432,
    dbname="transactions",
    user="nicole",
    password="local_dev_only",
)

INSERT_SQL = """
INSERT INTO bronze.raw_transactions (
    transaction_id, customer_id, merchant_id, merchant_name,
    category, amount, currency, transaction_ts, status, source_file
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def main():
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"),
        "group.id": "bronze-loader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(["transactions"])

    conn = psycopg2.connect(**CONNECTION)
    loaded = 0
    idle_polls = 0

    try:
        while idle_polls < 5:
            msg = consumer.poll(1.0)
            if msg is None:
                idle_polls += 1
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            idle_polls = 0
            event = json.loads(msg.value())
            with conn.cursor() as cursor:
                cursor.execute(INSERT_SQL, (
                    event["transaction_id"],
                    str(event["customer_id"]),
                    str(event["merchant_id"]),
                    event["merchant_name"],
                    event["category"],
                    str(event["amount"]),
                    event["currency"],
                    event["transaction_ts"],
                    event["status"],
                    "kafka:transactions",
                ))
            conn.commit()
            consumer.commit(msg)
            loaded += 1
            print(f"Loaded {event['transaction_id']} "
                  f"(offset {msg.offset()})")
    finally:
        consumer.close()
        conn.close()

    print(f"Done. Loaded {loaded} events into bronze.")


if __name__ == "__main__":
    main()