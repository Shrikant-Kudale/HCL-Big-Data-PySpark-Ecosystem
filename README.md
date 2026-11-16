# HCL-Big-Data-PySpark-Ecosystem

A 12-day, production-style Big Data engineering sprint (**2026-11-16 -> 2026-11-27**) that takes a classic **Hadoop** foundation (HDFS, YARN, MapReduce, Hive, HBase) through **Apache Spark 4.x / PySpark**, **Kafka + Structured Streaming**, **Delta Lake / Apache Iceberg Lakehouses**, **MLlib**, and an end-to-end **Telecom CDR + Banking Fraud** capstone orchestrated by **Apache Airflow**.

> All code is written for a real cluster (YARN + HDFS + Kafka). Nothing here has been executed locally; hostnames, queues and paths follow a representative HCLTech-style topology and should be adapted to your environment.

## Hadoop-to-Spark 4.x Lakehouse Architecture
```
Sources (CDR switches, core banking, apps, logs)
        |
   Kafka (KRaft, 3 brokers)  ----------------------+---- Batch landing (HDFS WebHDFS / distcp)
        |                                          |
 Spark Structured Streaming                  Hive / MapReduce (legacy batch)
        |                                          |
   Bronze (Delta, raw) --> Silver (validated, dedup, MERGE) --> Gold (marts, KPIs, Customer-360, fraud alerts)
        |                         |                                   |
   Iceberg (open tables)     MLlib features                   BI / CRM / Case management / HBase serving
                    Orchestration: Apache Airflow     Compute: YARN (queues: streaming, etl, ml)
```

### Cluster Topology (reference)
| Tier | Nodes | Role |
|---|---|---|
| Masters | 2x NameNode (HA) + 3x JournalNode, 2x ResourceManager (HA), Hive Metastore, HiveServer2 | Metadata & scheduling |
| Workers | 40-120x (64 vCPU / 256 GB / 12x 8 TB) running DataNode + NodeManager | Storage + compute |
| Streaming | 3x Kafka brokers (KRaft), Schema Registry | Event backbone |
| Serving | HBase RegionServers, Thrift gateway | Low-latency lookups |
| Orchestration | Airflow scheduler + workers | Batch DAGs |

## 12-Day Roadmap
| Day | Date | Topic | Main deliverables |
|---|---|---|---|
| [Day-01](Day-01) | 2026-11-16 | Big Data foundations & Hadoop architecture | HDFS CLI + Python ingestion, HA/YARN configs |
| [Day-02](Day-02) | 2026-11-17 | MapReduce internals | Hadoop Streaming jobs, MR vs Spark comparison |
| [Day-03](Day-03) | 2026-11-18 | Hive & HBase | Partitioning/bucketing HQL, ORC/Parquet, HBase row-key design |
| [Day-04](Day-04) | 2026-11-19 | Spark architecture & RDDs | Fault-tolerant RDD log parsing, lineage demos |
| [Day-05](Day-05) | 2026-11-20 | DataFrames & nested data | StructType enforcement, VARIANT, explode family |
| [Day-06](Day-06) | 2026-11-21 | Spark SQL, windows, UDFs | Window analytics, Arrow/Pandas UDFs, Catalyst plans |
| [Day-07](Day-07) | 2026-11-22 | Joins, skew, AQE | Join strategies, salting, AQE config |
| [Day-08](Day-08) | 2026-11-23 | Memory, caching, tuning | Persistence, partition sizing, production spark-submit |
| [Day-09](Day-09) | 2026-11-24 | Kafka + Structured Streaming | Producer/consumer, watermarks, windows, dedup |
| [Day-10](Day-10) | 2026-11-25 | Delta Lake & Iceberg | Medallion, MERGE CDC, time travel, hidden partitioning |
| [Day-11](Day-11) | 2026-11-26 | MLlib at scale | Pipelines, RF/GBT, CrossValidator, ALS |
| [Day-12](Day-12) | 2026-11-27 | Capstone | Kafka -> Delta Medallion -> Customer-360 -> fraud scoring -> Airflow |

## Folder Index
Each `Day-XX/` folder contains `README.md` (concepts, execution internals, use cases, runbook), `metadata.json`, and the implementation files for that day.

## Root Files
- `repo_metadata.json` - repository metadata and the day-by-day manifest of folders, dates and files.
- `backdate_commit_pipeline.py` - interactive script that creates a chronological commit history (see below).

## Building the Commit History
```bash
python backdate_commit_pipeline.py
# Enter minimum commits per day (e.g., 1): 2
# Enter maximum commits per day (e.g., 8): 6
git remote add origin https://github.com/<your-username>/HCL-Big-Data-PySpark-Ecosystem.git
git push -u origin main
```
The script initialises Git on branch `main` if needed, creates a random number of commits per day within your range, timestamps them between 09:15 and 22:45 IST on the matching date, and always produces a real diff for each commit.

## Prerequisites to Run the Code on a Cluster
Hadoop 3.3+, Spark 4.0.x (Java 17+, Scala 2.13), Kafka 3.7+/4.x, Hive 3.1/4.x, HBase 2.5+, Python 3.10+ with `pyspark`, `delta-spark`, `pyyaml`, `pandas`, `pyarrow`, `kafka-python`, `happybase`, `hdfs`; Airflow 2.9+ with the Spark provider.
