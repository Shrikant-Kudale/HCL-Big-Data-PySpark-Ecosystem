# Day-01 (2026-11-16): Enterprise Big Data Foundations & Hadoop Ecosystem Architecture

## 1. The 5 Vs at Petabyte Scale (HCLTech Telecom Context)
| V | Telecom / BFSI reality | Architectural consequence |
|---|---|---|
| Volume | 4-6 TB/day of CDR + signalling from a 100M-subscriber operator; 2+ PB retained | Horizontal scale-out on commodity nodes, erasure coding for cold tiers |
| Velocity | 200K-1M events/sec during peak (SMS/voice/data sessions) | Kafka as the ingestion buffer, micro-batch/stream processing downstream |
| Variety | Fixed-width CDR, JSON app events, Avro billing, PDFs, network logs | Schema-on-read, columnar curation layers (ORC/Parquet) |
| Veracity | Duplicate CDRs from switch retransmits, clock skew, partial records | Validation + dedup in Silver layer, data-quality quarantine |
| Value | Churn, fraud, network optimization, regulatory reporting | Serving layers (Hive/Spark SQL, HBase, feature store) |

## 2. HDFS Internals
- **NameNode** holds the namespace (fsimage + edit log) in heap. Rule of thumb: ~150 bytes per file/block object, so 1 PB of 256 MB blocks is cheap but 500M small files is not. HA is delivered with Active/Standby NameNodes, JournalNodes (QJM, odd quorum of 3/5) and ZKFC for automatic failover.
- **DataNode** stores blocks, sends heartbeats (3 s) and block reports (6 h default). Missing 10 minutes of heartbeats marks the node dead and triggers re-replication.
- **Replication & rack awareness**: with `dfs.replication=3` the default placement is replica 1 on the writer's node, replica 2 on a *different rack*, replica 3 on another node of that second rack. This survives a full rack loss while limiting cross-rack write traffic. Rack mapping is supplied by `net.topology.script.file.name` (see `cluster_config/rack_topology.sh`).
- **Block size**: 256 MB (`dfs.blocksize=268435456`) lowers NameNode metadata and gives each map/Spark task a meaningful amount of work.
- **Write pipeline**: client -> DN1 -> DN2 -> DN3, packets of 64 KB acknowledged in reverse; `dfs.client.block.write.retries` and pipeline recovery handle DN loss mid-write.

## 3. YARN Resource Negotiation
1. Client submits an application -> **ResourceManager** (Scheduler + ApplicationsManager) launches the **ApplicationMaster** (AM) in container 0.
2. AM requests containers (vcores/MB, locality hints) from the Scheduler (Capacity Scheduler queues: `etl`, `adhoc`, `ml`).
3. **NodeManagers** launch containers, enforce cgroup/memory limits, and report heartbeats.
4. Spark on YARN: Driver runs in the AM (`--deploy-mode cluster`) or the client; each Executor is a YARN container sized by `spark.executor.memory + memoryOverhead`.

## 4. Execution flow of a Day-01 ingestion
`hdfs_ingestion.sh` (bulk, CLI) and `hdfs_ingest.py` (WebHDFS, programmatic, checksum-verified) both land raw CDR into `/data/telecom/raw/cdr/dt=YYYY-MM-DD`. Raw is immutable; downstream layers are derived.

## 5. Production Runbook
| Symptom | Likely cause | Action |
|---|---|---|
| `Name node is in safe mode` | Block reports below `dfs.namenode.safemode.threshold-pct` after restart | `hdfs dfsadmin -safemode get`; wait for DN reports; never force-leave before checking `hdfs fsck /` |
| Under-replicated blocks growing | DN down/decommissioning, disk failures | `hdfs fsck / -files -blocks \| grep -i under`; `hdfs dfsadmin -report`; restore the DN, then `hdfs dfs -setrep` if needed |
| NameNode GC pauses | Millions of small files | Compact files (Day-08 `coalesce`, Hive `CONCATENATE`), use HAR/ORC, raise heap, enable G1GC |
| Skewed disk usage | New DNs added | `hdfs balancer -threshold 5` during off-peak, throttle with `dfs.datanode.balance.bandwidthPerSec` |
| YARN app stuck ACCEPTED | Queue capacity exhausted | `yarn queue -status etl`; check `maximum-am-resource-percent`, preempt or resize queues |
