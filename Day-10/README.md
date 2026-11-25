# Day-10 (2026-11-25): Modern Lakehouse Architecture - Delta Lake & Apache Iceberg (Medallion Pattern)

## 1. Why a Lakehouse
Classic data lakes (Parquet on HDFS/object store) lack ACID, schema enforcement and safe concurrent writers. Warehouses lack open formats and cheap storage. A **table format** (Delta Lake, Apache Iceberg, Hudi) adds a transaction log/metadata layer on top of Parquet files, giving warehouse semantics on lake storage.

## 2. Medallion Architecture
| Layer | Content | Rules |
|---|---|---|
| **Bronze** | Raw, append-only copy of source (Kafka/CDC/files) + ingestion metadata | No business logic, keep original payload, enables replay |
| **Silver** | Cleaned, typed, deduplicated, conformed entities | Schema enforcement, DQ expectations, quarantine bad rows, `MERGE` for CDC |
| **Gold** | Aggregated, business-level marts / features | Star schemas, KPIs, ML feature tables, optimized for BI queries |

## 3. Delta Lake Internals
- `_delta_log/` holds JSON commits (`000...N.json`) and periodic Parquet **checkpoints** every 10 commits. A reader replays the log to learn the current file set.
- **ACID** via optimistic concurrency: writers commit by atomically creating the next log file; conflicting commits (overlapping files) retry or fail.
- `MERGE INTO` performs upserts/deletes (CDC): scan to find touched files, rewrite them. Use partition/predicate pruning in the `ON` clause to limit rewrite scope; enable `delta.enableDeletionVectors` to avoid rewriting whole files.
- **Schema enforcement** rejects mismatching writes; **evolution** via `mergeSchema` or `spark.databricks.delta.schema.autoMerge.enabled`.
- **Time travel**: `VERSION AS OF n` / `TIMESTAMP AS OF`, `RESTORE TABLE`; retention governed by `delta.logRetentionDuration` and `VACUUM` (default 7 days).
- **Maintenance**: `OPTIMIZE` (bin-pack small files to ~1 GB), `ZORDER BY (cols)` (multi-dimensional clustering for data skipping), `VACUUM`, auto-compaction and optimized writes.

## 4. Apache Iceberg Highlights
- Metadata tree: catalog pointer -> `metadata.json` -> manifest list -> manifests -> data files; snapshots enable time travel and atomic commits.
- **Hidden partitioning**: partition by transforms of columns (`days(event_ts)`, `bucket(16, customer_id)`); users filter on `event_ts` and Iceberg prunes automatically - no `dt` column to maintain and **partition evolution** without rewriting data.
- Row-level ops via copy-on-write or merge-on-read (position/equality deletes); maintenance procedures `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files`.

## 5. Delta vs Iceberg (selection notes)
Delta: deepest Spark integration, simple log, strong streaming support. Iceberg: engine-neutral (Spark, Flink, Trino, Snowflake), hidden partitioning and partition evolution. HCLTech guidance: choose by ecosystem; UniForm/XTable can expose one as the other.

## 6. Files
`medallion_delta_pipeline.py`, `delta_merge_cdc.py`, `delta_maintenance.sql`, `iceberg_hidden_partitioning.py`, `cdc_changes_sample.csv`.

## 7. Enterprise Use Case
Core-banking account CDC (Debezium) lands in Bronze, Silver applies inserts/updates/deletes with `MERGE`, Gold exposes daily balances and regulatory reports with full audit/time-travel for 7 years of reproducibility.

## 8. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| `ConcurrentModificationException`/conflict on MERGE | Two writers touching same files | Partition-scope MERGE conditions, serialize writers, retry with backoff |
| Slow reads, thousands of tiny files | Streaming micro-batches | `OPTIMIZE`, auto-compaction, longer triggers |
| `DeltaAnalysisException: schema mismatch` | Source added/changed column | Approve via `mergeSchema`, or fix upstream contract |
| Time travel `VersionNotFound` | `VACUUM`/log cleanup removed files | Increase retention before vacuuming, never vacuum below 7 days with active readers |
| Storage keeps growing | No VACUUM / snapshot expiry | Scheduled `VACUUM`, Iceberg `expire_snapshots` + `remove_orphan_files` |
