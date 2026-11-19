# Day-04 (2026-11-19): Apache Spark 4.x Architecture & Resilient Distributed Datasets (RDDs)

## 1. Runtime Architecture
- **Driver** - runs `main()`, owns the `SparkContext`/`SparkSession`, builds the logical plan, the DAG and schedules tasks (`DAGScheduler` -> `TaskScheduler`).
- **Cluster Manager** - YARN, Kubernetes or Standalone; only allocates containers/pods.
- **Executors** - JVM processes holding task slots (`spark.executor.cores`), the block manager (cache + shuffle files) and heartbeats to the driver.
- **Spark 4.x notes**: Scala 2.13/Java 17+ baseline, ANSI SQL mode on by default, `VARIANT` type, Spark Connect as the thin-client protocol, improved Python data sources and `transformWithState` for arbitrary stateful streaming.

## 2. Lazy Evaluation & Lineage
Transformations (`map`, `filter`, `reduceByKey`) only extend a lineage graph. **Actions** (`count`, `collect`, `saveAsTextFile`) trigger a job. If a partition is lost, Spark recomputes it from lineage - fault tolerance without replicating data. Long lineages (iterative jobs) are cut with `checkpoint()`.

## 3. Narrow vs Wide Transformations
| | Narrow | Wide |
|---|---|---|
| Dependency | 1 parent partition -> 1 child partition | Many parents -> many children |
| Examples | `map`, `filter`, `flatMap`, `union`, `coalesce` | `reduceByKey`, `groupByKey`, `join`, `repartition`, `distinct` |
| Cost | Pipelined within a stage, no network | **Shuffle**: write map outputs to local disk, fetch over network, defines a **stage boundary** |

## 4. Job -> Stage -> Task
`action` -> **Job** -> split at shuffle boundaries into **Stages** (ShuffleMapStage / ResultStage) -> one **Task** per partition. Tasks within a stage run in parallel up to total executor cores; a stage needs all parents complete.

## 5. Key RDD Patterns in this folder
- `rdd_log_parser.py`: fault-tolerant parsing of malformed lines using accumulators, `reduceByKey` (map-side combine) vs `groupByKey` (no combine), `aggregateByKey` for multi-metric aggregation, `toDebugString()` for lineage, `checkpoint()`.
- `rdd_lineage_demo.py`: persists a reused RDD, shows partition counts, stage boundaries and `mapPartitions` for per-partition resource initialisation.

## 6. Enterprise Use Case
Pre-DataFrame legacy log estate at a telecom NOC: free-form syslog lines from 5,000 base stations; RDDs give full control to salvage irregular records before structured loading.

## 7. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| `ExecutorLostFailure ... exit 137` | Container OOM-killed by YARN | Increase `spark.executor.memoryOverhead`, reduce cores/executor |
| `Task not serializable` | Closure captures a non-serializable object | Create resources inside `mapPartitions`; use broadcast variables |
| One task takes 100x longer | Skewed key | Day-07 salting / AQE |
| `FetchFailedException` | Lost executor holding shuffle files | External shuffle service / shuffle tracking, retry; check node health |
| Driver OOM on `collect()` | Pulling large data to driver | Use `take`, `takeOrdered`, write to storage |
