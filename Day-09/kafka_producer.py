"""
Day-09: Synthetic card-transaction event producer (partitioned by customer_id for per-customer ordering).
Dependencies: pip install kafka-python
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

MERCHANTS = [("Amazon", "ECOMMERCE"), ("Swiggy", "FOOD"), ("Uber", "TRAVEL"), ("BigBasket", "GROCERY"),
             ("IRCTC", "TRAVEL"), ("Shell", "FUEL"), ("Apollo", "HEALTH")]
CHANNELS = ["CARD", "UPI", "NETBANKING"]


def make_event(late_probability=0.05, duplicate_pool=None):
    now = datetime.now(timezone.utc)
    event_ts = now - timedelta(minutes=random.randint(1, 12)) if random.random() < late_probability else now
    merchant, category = random.choice(MERCHANTS)
    event = {
        "event_id": str(uuid.uuid4()),
        "customer_id": random.randint(1000, 1500),
        "merchant": merchant,
        "category": category,
        "channel": random.choice(CHANNELS),
        "amount": round(random.lognormvariate(6.0, 1.0), 2),
        "event_ts": event_ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
    }
    if duplicate_pool is not None and duplicate_pool and random.random() < 0.03:
        return random.choice(duplicate_pool)          # simulate at-least-once duplicate delivery
    if duplicate_pool is not None:
        duplicate_pool.append(event)
        del duplicate_pool[:-50]
    return event


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="broker1.hcl-bigdata.local:9092")
    parser.add_argument("--topic", default="bank.card.transactions")
    parser.add_argument("--rate", type=int, default=200, help="events per second")
    parser.add_argument("--count", type=int, default=100000)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap.split(","),
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,      # preserves ordering during retries
        linger_ms=20,
        batch_size=64 * 1024,
        compression_type="gzip",
    )

    def on_error(exc):
        print(f"delivery failed: {exc}")

    pool, sent = [], 0
    interval = 1.0 / args.rate
    try:
        for _ in range(args.count):
            event = make_event(duplicate_pool=pool)
            producer.send(args.topic, key=event["customer_id"], value=event).add_errback(on_error)
            sent += 1
            if sent % 1000 == 0:
                producer.flush()
                print(f"sent={sent}")
            time.sleep(interval)
    except KafkaError as exc:
        print("fatal producer error:", exc)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
