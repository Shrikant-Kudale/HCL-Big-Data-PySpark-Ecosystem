# Day-12 (2026-11-27): End-to-End Capstone - Telecom CDR & Banking Fraud Real-Time Lakehouse Pipeline

## 1. Business Scenario (HCLTech Converged Telecom + BFSI Platform)
A telecom-bank partnership (mobile wallet / carrier billing) needs a single real-time platform that:
1. Ingests **CDR events** (voice/data/SMS) and **card/UPI transactions** from Kafka.
2. Builds governed **Bronze -> Silver -> Gold** Delta tables with Structured Streaming.
3. Creates a **Customer-360** joining telecom behaviour with banking activity (skew-safe).
4. Scores each transaction with an **MLlib fraud model** and writes alerts within seconds.
5. Orchestrates batch components (feature refresh, model retraining, maintenance) with **Airflow** and deploys with production `spark-submit` scripts.

## 2. Architecture
```
 Telecom switches --> Kafka telecom.cdr.events ----\                                  /--> Gold: customer_360 (Delta) --> BI / CRM
                                                    +--> Bronze (raw, append) --> Silver (validated, dedup, MERGE) --+--> Gold: fraud_alerts (Delta) --> Case mgmt / Kafka alerts
 Core banking/UPI --> Kafka bank.card.transactions -/                                  \--> Gold: txn_kpis_5m (windowed)
                                          Airflow: nightly features -> weekly retrain -> OPTIMIZE/VACUUM -> DQ report
```
Cluster topology: 3 Kafka brokers (KRaft), YARN cluster (Capacity Scheduler: `streaming`, `etl`, `ml` queues), HDFS/object storage lakehouse, Hive Metastore, Airflow on Kubernetes.

## 3. Pipeline Components
| File | Purpose | Key techniques |
|---|---|---|
| `pipeline_config.yml` | Central config: topics, paths, thresholds | Externalised configuration |
| `kafka_to_bronze.py` | Two Kafka streams -> Bronze Delta | Offsets/lineage columns, `maxOffsetsPerTrigger`, checkpoints |
| `bronze_to_silver_gold.py` | Streaming validation, dedup, MERGE to Silver, windowed Gold KPIs | Watermarks, `dropDuplicatesWithinWatermark`, foreachBatch MERGE, quarantine |
| `customer360_skew_join.py` | Batch Customer-360 build | Broadcast + AQE + hot-key salting |
| `fraud_model_training.py` | Train GBT pipeline on labelled history | Class weights, CrossValidator, PR-AUC |
| `fraud_scoring_stream.py` | Real-time scoring + alerts | Loaded `PipelineModel`, stream-static join, rule + model ensemble |
| `airflow_dag_telecom_banking_lakehouse.py` | Orchestration | SparkSubmitOperator, sensors, SLA, retries, branching |
| `spark_submit_deploy.sh` | Production deployment | Per-job resources, queues, packages, checkpoint safety |

## 4. Design Decisions
- **Exactly-once effect**: replayable Kafka source + checkpoints + idempotent MERGE sinks.
- **Late data**: 10-minute watermark for CDR, 15 minutes for payments; later events routed by reprocessing job.
- **Skew**: enterprise APN subscribers and `NULL` customer keys isolated before joining; AQE handles residual skew.
- **Security**: PII (MSISDN) hashed in Gold with a salted SHA-256; raw values only in restricted Bronze/Silver zones.
- **Observability**: streaming `lastProgress` metrics, input vs processing rate, consumer lag, DQ counts in a metrics table.

## 5. Failure Scenarios & Runbook
| Scenario | Detection | Recovery |
|---|---|---|
| Streaming query dies | YARN app state, Airflow sensor, Prometheus lag alert | Restart with the same checkpoint; investigate cause from driver logs |
| Kafka retention shorter than outage | `failOnDataLoss` error | Reload gap from Bronze/DR, start with new checkpoint and idempotent MERGE |
| Fraud model degradation | PR-AUC drift, alert-rate drift | Retrain DAG, champion/challenger shadow scoring, rollback model path |
| Gold double counts after retry | Row-count reconciliation | MERGE keys, `replaceWhere` for batch partitions |
| Small file explosion in Bronze | `DESCRIBE DETAIL` numFiles | Scheduled `OPTIMIZE`, longer trigger, optimized writes |
| Skewed Customer-360 job | Stage tail latency | Verify hot-key list, increase salt buckets |

## 6. Run Order (production)
1. `spark_submit_deploy.sh bronze` (long-running streaming), then `silver_gold`, `scoring`.
2. Airflow DAG `telecom_banking_lakehouse_daily` triggers customer-360, retraining (weekly), maintenance.
3. Validate with the SQL checks listed at the end of `spark_submit_deploy.sh`.
