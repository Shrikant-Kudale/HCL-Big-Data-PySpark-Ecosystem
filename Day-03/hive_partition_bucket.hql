-- Day-03: Static/dynamic partitioning and bucketing
USE telecom;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=2000;
SET hive.exec.max.dynamic.partitions.pernode=500;
SET hive.optimize.sort.dynamic.partition=true;
SET hive.vectorized.execution.enabled=true;
SET hive.cbo.enable=true;

CREATE TABLE IF NOT EXISTS cdr_curated (
  cdr_id        STRING,
  msisdn        STRING,
  call_type     STRING,
  start_ts      TIMESTAMP,
  duration_sec  INT,
  bytes_used    BIGINT,
  cell_id       STRING,
  charge_inr    DECIMAL(10,2)
)
PARTITIONED BY (dt STRING, circle STRING)
CLUSTERED BY (msisdn) SORTED BY (start_ts) INTO 32 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY', 'orc.bloom.filter.columns'='msisdn,cell_id', 'orc.create.index'='true');

-- STATIC partition insert: both partition values fixed in the statement
INSERT OVERWRITE TABLE cdr_curated PARTITION (dt='2026-11-16', circle='MH')
SELECT cdr_id, msisdn, call_type, start_ts, duration_sec, bytes_used, cell_id, charge_inr
FROM raw_cdr
WHERE dt='2026-11-16' AND circle='MH';

-- DYNAMIC partition insert: partition columns are the LAST columns of the SELECT
INSERT OVERWRITE TABLE cdr_curated PARTITION (dt, circle)
SELECT cdr_id, msisdn, call_type, start_ts, duration_sec, bytes_used, cell_id, charge_inr, dt, circle
FROM raw_cdr
WHERE dt BETWEEN '2026-11-16' AND '2026-11-18'
DISTRIBUTE BY dt, circle;   -- one reducer set per partition => fewer small files

-- Partition pruning: only dt=2026-11-16/circle=MH directories are read
EXPLAIN DEPENDENCY
SELECT call_type, SUM(charge_inr) AS revenue
FROM cdr_curated
WHERE dt='2026-11-16' AND circle='MH'
GROUP BY call_type;

-- Bucketed join / sampling
SET hive.optimize.bucketmapjoin=true;
SET hive.optimize.bucketmapjoin.sortedmerge=true;
SELECT * FROM cdr_curated TABLESAMPLE (BUCKET 1 OUT OF 32 ON msisdn) WHERE dt='2026-11-16' LIMIT 100;

-- Statistics for the cost-based optimizer
ANALYZE TABLE cdr_curated PARTITION (dt, circle) COMPUTE STATISTICS;
ANALYZE TABLE cdr_curated PARTITION (dt, circle) COMPUTE STATISTICS FOR COLUMNS msisdn, call_type, charge_inr;

-- Compact small files in a partition
ALTER TABLE cdr_curated PARTITION (dt='2026-11-16', circle='MH') CONCATENATE;
