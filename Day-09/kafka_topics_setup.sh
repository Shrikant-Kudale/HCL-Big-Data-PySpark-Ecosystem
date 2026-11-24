#!/usr/bin/env bash
# Day-09: Create and configure Kafka topics (KRaft cluster, 3 brokers)
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-broker1.hcl-bigdata.local:9092,broker2.hcl-bigdata.local:9092,broker3.hcl-bigdata.local:9092}"
KAFKA_BIN="${KAFKA_HOME:-/opt/kafka}/bin"

create_topic() {
  local name="$1" partitions="$2" retention_ms="$3" cleanup="${4:-delete}"
  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --create --if-not-exists \
    --topic "${name}" --partitions "${partitions}" --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config retention.ms="${retention_ms}" \
    --config cleanup.policy="${cleanup}" \
    --config compression.type=producer \
    --config segment.bytes=1073741824
}

create_topic bank.card.transactions 24 604800000        # 7 days
create_topic telecom.cdr.events      48 259200000        # 3 days
create_topic bank.card.transactions.dlq 6 2592000000     # 30 days dead letter
create_topic customer.profile.changelog 12 -1 compact    # compacted changelog

echo "--- Topic description ---"
"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic bank.card.transactions

echo "--- Consumer group lag ---"
"${KAFKA_BIN}/kafka-consumer-groups.sh" --bootstrap-server "${BOOTSTRAP}" --describe --group risk-stream-cg || true

echo "--- Raise partitions (irreversible; key->partition mapping changes) ---"
echo "kafka-topics.sh --alter --topic bank.card.transactions --partitions 36"

echo "--- Smoke test ---"
"${KAFKA_BIN}/kafka-console-producer.sh" --bootstrap-server "${BOOTSTRAP}" --topic bank.card.transactions <<< '{"event_id":"smoke-1"}'
"${KAFKA_BIN}/kafka-console-consumer.sh" --bootstrap-server "${BOOTSTRAP}" --topic bank.card.transactions --from-beginning --max-messages 1 --timeout-ms 10000 || true
