# Day-09 (2026-11-24): Real-Time Event Streaming with Apache Kafka & Spark Structured Streaming

## 1. Kafka Fundamentals
- **Topic** = append-only, partitioned commit log; **partition** = unit of parallelism and ordering (ordering is guaranteed only within a partition, chosen by key hash).
- **Replication**: leader + followers (`replication.factor=3`, `min.insync.replicas=2`, producer `acks=all`) tolerates a broker loss without data loss. KRaft replaces ZooKeeper in modern clusters.
- **Consumer group**: partitions are divided among members; max useful consumers = partition count. **Offsets** are committed per group per partition; rebalances occur on membership change.
- **Retention**: time/size based, or log compaction (keep latest per key) for changelog topics.

## 2. Structured Streaming Model
An unbounded table; each trigger processes new rows incrementally using the same DataFrame API.
- **Micro-batch** (default): `trigger(processingTime="30 seconds")` or `availableNow=True` (drain backlog then stop - ideal for cost-efficient incremental batch). Offset ranges are planned, written to the checkpoint `offsets/` log, processed, then recorded in `commits/`.
- **Real-time mode / continuous** options exist for ultra-low latency but micro-batch with 1-30 s triggers covers most telecom/BFSI SLAs.
- **Exactly-once end-to-end** needs a replayable source (Kafka offsets), deterministic processing, and an idempotent/transactional sink (Delta `foreachBatch` + MERGE or txn-id).

## 3. Event Time, Watermarks and Windows
- **Event-time** (timestamp inside the payload) differs from processing time; networks reorder and delay.
- **Watermark** `withWatermark("event_ts", "10 minutes")`: the engine tracks `max(event_ts) - delay`; windows older than the watermark are finalized and their state dropped; later rows are discarded. Trade-off: larger delay = more correctness + more state memory.
- **Tumbling** `window(ts, "5 minutes")`, **Sliding** `window(ts, "10 minutes", "2 minutes")`, **Session** windows via `session_window`.
- Output modes: `append` (emit when window closes - requires watermark), `update`, `complete`.

## 4. Stateful Processing
`dropDuplicates(["event_id"])` keeps state forever unless combined with a watermark; use `dropDuplicatesWithinWatermark(["event_id"])` (or include the event-time column) to bound state. State is stored in the RocksDB provider (`spark.sql.streaming.stateStore.providerClass`) for large state; Spark 4 `transformWithState` supports custom state with TTL.

## 5. Checkpointing
The checkpoint directory (offsets, commits, state, metadata) is the pipeline's identity. Never share or delete it casually; changing aggregation logic or the query plan may require a new checkpoint. Store on HDFS/object storage with a lifecycle policy.

## 6. Files
`kafka_topics_setup.sh` (topics + configs), `kafka_producer.py` (synthetic transaction events), `kafka_consumer.py` (consumer-group reader with manual commits), `structured_streaming_windows.py` (watermark + windows), `streaming_dedup.py` (stateful dedup + foreachBatch to Delta).

## 7. Enterprise Use Case
BFSI card-authorization stream: 20K events/s, 5-minute and sliding 15-minute spend aggregates per merchant category for real-time risk dashboards, with late-arriving POS events tolerated for 10 minutes.

## 8. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| Growing consumer lag | Under-provisioned consumers/executors or slow sink | Add partitions/executors, tune `maxOffsetsPerTrigger`, profile the sink |
| State store grows without bound | No watermark on aggregation/dedup | Add watermark; use RocksDB; set state TTL |
| `Data source ... failOnDataLoss` error | Offsets aged out of retention | Increase retention, restart from `earliest` with a new checkpoint (accept replay), set `failOnDataLoss=false` only knowingly |
| Duplicate rows in sink | Non-idempotent sink on retry | `foreachBatch` + MERGE keyed on event_id |
| Frequent rebalances | `session.timeout.ms` too low / long processing | Tune `max.poll.interval.ms`, static membership (`group.instance.id`) |
