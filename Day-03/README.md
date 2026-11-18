# Day-03 (2026-11-18): Apache Hive Data Warehousing, Partitioning, Bucketing & HBase NoSQL

## 1. Hive Architecture
Client (Beeline/JDBC) -> **HiveServer2** -> compiler (parser, semantic analyzer, CBO via Calcite) -> execution engine (Tez, or Spark) -> **Metastore** (RDBMS holding schemas, partitions, stats) -> data in HDFS. Hive is *schema-on-read* over files.

## 2. Managed vs External Tables
| | Managed (internal) | External |
|---|---|---|
| Data ownership | Hive owns the directory; `DROP TABLE` deletes data | Hive only owns metadata; `DROP` keeps files |
| Use | Curated, Hive-only marts (ACID/transactional ORC) | Raw landing zones shared with Spark/Kafka Connect/other engines |
Rule: raw & shared layers are EXTERNAL; derived marts can be managed.

## 3. Partitioning & Bucketing
- **Partitioning** creates one HDFS directory per value (`dt=2026-11-18/circle=MH`). Enables *partition pruning*. Keep partition cardinality low (hundreds/thousands, never millions) to avoid metastore and small-file explosion.
- **Static** partition: values given in the `INSERT`. **Dynamic**: values derived from the last SELECT columns; requires `hive.exec.dynamic.partition.mode=nonstrict` and limits `hive.exec.max.dynamic.partitions`.
- **Bucketing** hashes a high-cardinality column into a fixed number of files (`CLUSTERED BY (customer_id) INTO 32 BUCKETS`). Enables bucket map joins, sort-merge-bucket (SMB) joins and efficient sampling.

## 4. File Formats & Compression
| Format | Type | Strengths |
|---|---|---|
| ORC | Columnar, stripes of ~64-256 MB, light-weight indexes + Bloom filters, ACID support | Best for Hive/Tez, 70-90% smaller than text |
| Parquet | Columnar, row groups + dictionary/RLE encoding | Best cross-engine (Spark, Trino, Impala) |
Codecs: Snappy (fast, default), ZLIB/ZSTD (higher ratio for cold data).

## 5. HBase for Low-Latency Random Access
HBase is a wide-column LSM store on HDFS: writes go to WAL + MemStore, flush to immutable HFiles, minor/major compactions merge them. Regions are sharded by row-key range and served by RegionServers.
**Row-key design is the schema**:
- Avoid monotonically increasing keys (hot-spotting one region). Use a salt prefix (`hash(customer_id) % N`) or reversed id.
- Put the entity first, then reversed timestamp (`Long.MAX_VALUE - ts`) so the newest events scan first.
- Example: `<salt 2 digits>|<customer_id>|<reverse_ts>`; scan `[prefix, prefix+1)` returns a customer's latest transactions in milliseconds.
- Pre-split tables to the salt count; use a single short column family; TTL for ephemeral data.

## 6. Enterprise Use Case
BFSI customer-360 serving: nightly Hive ORC mart for analysts; HBase table for the mobile app to fetch the last 50 transactions in <10 ms.

## 7. Runbook
| Issue | Cause | Fix |
|---|---|---|
| `Number of dynamic partitions exceeds` | Wrong partition column / high cardinality | Raise `hive.exec.max.dynamic.partitions(.pernode)` only after validating cardinality |
| Many tiny files after dynamic insert | Each reducer writes to every partition | `DISTRIBUTE BY` partition cols or `hive.merge.tezfiles=true` |
| `MSCK REPAIR TABLE` slow | Huge external partition list | Use `ALTER TABLE ADD PARTITION` per-day, or partition projection patterns |
| HBase hot RegionServer | Sequential row keys | Salt/hash prefix, pre-split, `balance_switch true` |
| HBase scan timeouts | Large unbounded scans | Set `setCaching`, row-limit, use filters, server-side column projection |
