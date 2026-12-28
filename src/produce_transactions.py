"""Simulate a live transaction stream into Kafka (Redpanda).

Generates synthetic transaction events and publishes them, one by one,
to the 'transactions' topic, keyed by customer_id so that all events
for the same customer stay in order.
"""

import json
import random
import time
from datetime import datetime

from confluent_kafka import Producer

MERCHANTS = [
    (1, "SuperMarket A", "groceries"),
    (2, "Pharmacy B", "health"),
    (3, "Cafe C", "food"),
    (4, "Online Store D", "ecommerce"),
    (5, "Gas Station E", "transport"),
]

producer = Producer({"bootstrap.servers": "localhost:19092"})

delivered = 0


def on_delivery(err, msg):
    global delivered
    if err:
        print(f"Delivery failed: {err}")
    else:
        delivered += 1


def make_event(i):
    merchant_id, merchant_name, category = random.choice(MERCHANTS)
    amount = round(random.uniform(10, 900), 2)
    decline_prob = 0.05 + (amount / 900) * 0.45
    status = "declined" if random.random() < decline_prob else "approved"
    return {
        "transaction_id": f"TXS{int(time.time())}{i:03d}",
        "customer_id": random.randint(1, 30),
        "merchant_id": merchant_id,
        "merchant_name": merchant_name,
        "category": category,
        "amount": amount,
        "currency": "ILS",
        "transaction_ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status": status,
    }


def main(n=50):
    for i in range(n):
        event = make_event(i)
        producer.produce(
            "transactions",
            key=str(event["customer_id"]),
            value=json.dumps(event),
            callback=on_delivery,
        )
        producer.poll(0)
        print(f"Sent {event['transaction_id']} "
              f"customer={event['customer_id']} amount={event['amount']}")
        time.sleep(0.1)

    producer.flush()
    print(f"Done. Delivered {delivered}/{n} events.")


if __name__ == "__main__":
    main()