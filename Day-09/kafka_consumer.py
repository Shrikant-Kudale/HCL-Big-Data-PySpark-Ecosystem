"""
Day-09: Consumer-group reader with manual offset commits and a dead-letter topic for bad records.
Dependencies: pip install kafka-python
"""
import json
import signal

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = ["broker1.hcl-bigdata.local:9092", "broker2.hcl-bigdata.local:9092"]
TOPIC = "bank.card.transactions"
DLQ_TOPIC = "bank.card.transactions.dlq"
REQUIRED = {"event_id", "customer_id", "amount", "event_ts"}

running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def validate(event):
    missing = REQUIRED - event.keys()
    if missing:
        raise ValueError(f"missing fields: {sorted(missing)}")
    if float(event["amount"]) < 0:
        raise ValueError("negative amount")
    return event


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="risk-monitor-cg",
        enable_auto_commit=False,               # commit only after successful processing (at-least-once)
        auto_offset_reset="earliest",
        max_poll_records=500,
        session_timeout_ms=30000,
        max_poll_interval_ms=300000,
        value_deserializer=lambda b: b,         # decode manually so bad JSON can be routed to the DLQ
    )
    dlq = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    processed = bad = 0

    while running:
        batches = consumer.poll(timeout_ms=1000)
        for tp, records in batches.items():
            for rec in records:
                try:
                    event = validate(json.loads(rec.value.decode("utf-8")))
                    if float(event["amount"]) > 20000:
                        print(f"HIGH VALUE partition={tp.partition} offset={rec.offset} event={event['event_id']}")
                    processed += 1
                except (ValueError, KeyError, json.JSONDecodeError) as exc:
                    bad += 1
                    dlq.send(DLQ_TOPIC, key=rec.key, value=rec.value,
                             headers=[("error", str(exc).encode()), ("source_offset", str(rec.offset).encode())])
        if batches:
            consumer.commit()                   # synchronous commit of the batch just processed
            if processed % 5000 < 500:
                print(f"processed={processed} dlq={bad}")

    dlq.flush()
    consumer.close()


if __name__ == "__main__":
    main()
