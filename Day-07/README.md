# Day-07 (2026-11-22): Distributed Join Strategies, Data Skew Mitigation & AQE

## 1. Join Strategy Selection
| Strategy | How it works | When chosen | Cost / risk |
|---|---|---|---|
| **Broadcast Hash Join (BHJ)** | Small side collected to driver, broadcast to every executor, hash-probed locally - no shuffle of the big side | Small side < `spark.sql.autoBroadcastJoinThreshold` (default 10 MB) or `broadcast()` hint | Driver/executor OOM if the "small" table is not small; timeouts (`spark.sql.broadcastTimeout`) |
| **Sort-Merge Join (SMJ)** | Both sides shuffled by join key, sorted, merged | Default for large equi-joins | Two shuffles + sorts; skew-sensitive |
| **Shuffle Hash Join (SHJ)** | Shuffle both, build hash map of smaller partition | Hint `SHUFFLE_HASH` or when one side is much smaller per partition | Hash map must fit in memory per task |
| Broadcast Nested Loop / Cartesian | Non-equi joins | No equi keys | Quadratic - avoid |
Hints: `broadcast`, `merge`, `shuffle_hash`, `shuffle_replicate_nl` (`df.hint("merge")` or SQL `/*+ BROADCAST(c) */`).

## 2. Data Skew
Join/aggregate keys with power-law distribution (anonymous `NULL` customer, top merchant, default MSISDN) send most rows to one partition -> one straggler task, executor spill/OOM, a stage that "hangs at 199/200".
Detect: Spark UI stage -> task metrics (max vs median duration/shuffle read), `groupBy(key).count().orderBy(desc)`.

### Mitigations
1. **AQE skew join** (preferred, automatic): splits oversized shuffle partitions of one side and replicates the matching partition of the other.
2. **Salting**: add random suffix `0..S-1` to the skewed side's key, explode the small side across all salts, join on `(key, salt)`, then aggregate away the salt. Apply only to hot keys to limit replication (`skew_salting.py`).
3. **Isolate hot keys**: join hot keys with a broadcast path and the rest with the normal path, then `union`.
4. Filter/handle `NULL` keys before joining.
5. Pre-aggregate before join when the grain allows.

## 3. Adaptive Query Execution (default-on since 3.2, enhanced in 4.x)
Re-optimizes at shuffle-stage boundaries using *runtime* statistics:
- **Coalesce shuffle partitions** toward `spark.sql.adaptive.advisoryPartitionSizeInBytes` (64-128 MB) so `shuffle.partitions=2000` does not create 2000 tiny tasks.
- **Switch join strategy** at runtime (SMJ -> BHJ) when a side turns out small after filtering.
- **Skew join handling**: partition is skewed if larger than `skewedPartitionFactor` (5) x median *and* above `skewedPartitionThresholdInBytes` (256 MB).
- **Dynamic partition pruning** for star-schema joins.
See `aqe_config.py` and `Day-07/aqe_spark_defaults.conf`.

## 4. Enterprise Use Case
Telecom Customer-360: join 8 B CDR rows to a 100 M subscriber dimension. A handful of enterprise APN/MSISDNs and `NULL` subscriber IDs generate 30% of rows -> skew. Strategy: broadcast tiny rate-plan dimension, AQE skew join for subscriber join, salting for the extreme enterprise keys.

## 5. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| Stage stuck at last few tasks | Skew | Confirm with key histogram; enable AQE skew; salt hot keys |
| `Cannot broadcast the table that is larger than 8GB` | Wrong hint / stale stats | Remove hint, analyze table, raise `maxBroadcast`... only if memory allows |
| `BroadcastTimeoutException` | Slow collect of the build side | Pre-filter/cache build side; raise `spark.sql.broadcastTimeout` |
| Thousands of ~1 KB tasks | Excess shuffle partitions without AQE | Enable AQE coalescing, lower `shuffle.partitions` |
| Join result row count explodes | Duplicate keys on both sides | Deduplicate dimension, validate uniqueness |
