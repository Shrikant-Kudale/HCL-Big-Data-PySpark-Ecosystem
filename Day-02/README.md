# Day-02 (2026-11-17): MapReduce Paradigm & Distributed Batch Processing Internals

## 1. Lifecycle of a MapReduce Job on YARN
1. **InputSplit computation** - `FileInputFormat` creates splits (default = HDFS block, 256 MB here). One split -> one map task; the scheduler prefers a node holding the block (node-local > rack-local > off-rack).
2. **Map phase** - `RecordReader` converts bytes to `(key, value)`; user `map()` emits intermediate pairs into a circular in-memory buffer (`mapreduce.task.io.sort.mb`, 80% spill threshold).
3. **Combiner** - optional map-side mini-reducer run on spill. Must be associative and commutative (sum/count/max yes, average no). Cuts shuffle bytes dramatically for frequency jobs.
4. **Partitioner** - `hash(key) mod numReducers` decides destination reducer. Custom partitioners fix skew or enable total-order output.
5. **Shuffle & Sort** - reducers fetch their partition from every mapper's local disk over HTTP (`mapreduce.reduce.shuffle.parallelcopies`), merge-sort spill segments, and group by key.
6. **Reduce phase** - `reduce(key, Iterable<values>)` writes final output to HDFS (`part-r-00000...`) and `_SUCCESS`.

## 2. Hadoop Streaming (Python)
Streaming pipes records through stdin/stdout, so any language works. Mapper emits `key<TAB>value`; the framework sorts by key so the reducer sees contiguous groups and can use `itertools.groupby`. Files: `mapper_*.py`, `reducer_*.py`, `run_streaming_job.sh`.

## 3. MapReduce vs In-Memory (Spark)
| Aspect | MapReduce | Spark |
|---|---|---|
| Intermediate data | Always written to local disk + HDFS between jobs | Kept in memory/columnar, disk only on spill/shuffle |
| Iterative algorithms | Re-read input every iteration | Cache RDD/DataFrame once |
| Latency | JVM spin-up per task (seconds) | Long-lived executors (ms) |
| Fit | Very large, simple, one-pass ETL; strongest fault isolation | Multi-stage pipelines, SQL, ML, streaming |
`inmemory_vs_mapreduce.py` expresses the identical log-frequency logic in PySpark for comparison.

## 4. Tuning Levers
- Reducers: `mapreduce.job.reduces` ~ 0.95 x or 1.75 x (nodes x containers per node).
- Compression: `mapreduce.map.output.compress=true` with Snappy for shuffle, bzip2/LZO-indexed for splittable inputs (gzip is *not* splittable -> one mapper per file).
- Small files: use `CombineTextInputFormat` or compact upstream.
- Speculative execution (`mapreduce.map.speculative`) for stragglers; disable on non-idempotent sinks.

## 5. Enterprise Use Case
Daily web/IVR access-log analysis for a retail bank: count HTTP status classes and top endpoints across ~3 TB of logs to detect error-rate regressions after releases and to feed capacity planning.

## 6. Troubleshooting Runbook
| Symptom | Cause | Fix |
|---|---|---|
| Reducer 99% stuck | Key skew (one hot key) | Custom partitioner/salting, increase reducers, combiner |
| `Container killed ... running beyond physical memory` | Task heap + overhead > container | Raise `mapreduce.map.memory.mb`, lower `io.sort.mb`, check mapper for unbounded dicts |
| `Shuffle Error: Exceeded MAX_FAILED_UNIQUE_FETCHES` | Bad NodeManager disk/network | Blacklist node, verify `mapreduce_shuffle` aux-service |
| Streaming exit code 1 | Python exception in mapper | Read container stderr: `yarn logs -applicationId <id>`; mappers must tolerate malformed lines |
