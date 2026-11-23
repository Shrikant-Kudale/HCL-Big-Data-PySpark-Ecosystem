# Day-08 (2026-11-23): Memory Management, Caching, Partition Tuning & `spark-submit` Optimization

## 1. Executor Memory Layout (Unified Memory Manager)
```
Container (YARN) = spark.executor.memory (JVM heap) + spark.executor.memoryOverhead (+ pyspark memory, off-heap)
JVM heap:
  300 MB reserved
  usable = (heap - 300MB)
    spark.memory.fraction (0.6)  -> Unified region
         Storage  (cached blocks)   \  share a soft boundary:
         Execution (shuffles, joins, \  spark.memory.storageFraction (0.5) is the amount of storage
                    sorts, aggregations)/  immune to eviction; execution can evict cache beyond it
    remaining 0.4                 -> User memory (UDF objects, Python worker metadata, internal structures)
```
- **Execution** memory can evict cached blocks (down to the protected storage fraction); storage cannot evict execution.
- **Overhead** (default max(384 MB, 10%)) covers thread stacks, native libs, Arrow buffers and Python workers; PySpark often needs 15-25%.
- Off-heap (`spark.memory.offHeap.enabled/size`) reduces GC pressure for large executors.

## 2. Persistence Levels
`MEMORY_ONLY` (DataFrame default is `MEMORY_AND_DISK`), `MEMORY_AND_DISK` (spill whole partitions to disk instead of recomputing), `DISK_ONLY`, `*_SER`, `*_2` (replicated). Cache only data that is **reused** and **expensive**; always `unpersist()`. Trigger materialization with an action (`count`).

## 3. `repartition()` vs `coalesce()`
| | repartition(n) | coalesce(n) |
|---|---|---|
| Shuffle | Full, balanced | None (narrow), merges neighbours |
| Direction | Increase or decrease | Decrease only |
| Use | Fix skew, increase parallelism, partition by key | Reduce output files after filtering |
Sizing rule: 128-256 MB per partition on disk, 2-4 tasks per core, `spark.sql.shuffle.partitions` ~ shuffle size / 128 MB (or let AQE coalesce). Write with `repartition(col)` + `maxRecordsPerFile`/`partitionBy` to control files.

## 4. Avoiding OOM
- Executor OOM: reduce cores per executor (fewer concurrent tasks share heap), increase partitions, enable AQE, avoid `collect_list` on huge groups, prefer `reduceByKey/aggregate` over `groupByKey`.
- Container killed by YARN (exit 143/137): raise `memoryOverhead`.
- Driver OOM: avoid `collect`/`toPandas` on big data, raise `spark.driver.maxResultSize` only deliberately, limit broadcast sizes.
- GC: prefer G1GC (`-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35`), use Kryo, keep executors <= 5 cores and 16-32 GB.

## 5. Resource Sizing Example (node: 64 vCPU, 256 GB)
Leave 1 core + 8 GB for OS/NodeManager -> 63 cores. With 5 cores/executor -> 12 executors/node, ~ 20 GB each; heap 17 GB + overhead 3 GB. Dynamic allocation with shuffle tracking scales executors to demand.

## 6. Enterprise Use Case
Nightly 10 TB telecom revenue-assurance batch must finish in a 3-hour window and share YARN with ad-hoc queues; right-sizing + AQE + file compaction reduced runtime from 5 h to 2h10m.

## 7. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| `java.lang.OutOfMemoryError: Java heap space` in executor | Big partitions/hash map | More partitions, less cores/executor, increase heap |
| `Container killed by YARN for exceeding memory limits` | Native/Python memory | `memoryOverhead` up, tune Arrow batch size |
| Cache never seems to speed up | Not materialized or evicted | Run an action, check Storage tab, use `MEMORY_AND_DISK` |
| Job writes 20,000 tiny files | Too many partitions at write | `coalesce`/`repartition` before write, AQE, compaction job |
| Long GC pauses | Huge heaps, object churn | G1GC, Kryo, off-heap, smaller executors |
