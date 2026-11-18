-- Day-03: Columnar formats and compression comparison
USE telecom;

CREATE TABLE IF NOT EXISTS cdr_orc_zlib
STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB', 'orc.stripe.size'='268435456')
AS SELECT * FROM raw_cdr WHERE dt='2026-11-16';

CREATE TABLE IF NOT EXISTS cdr_orc_snappy
STORED AS ORC TBLPROPERTIES ('orc.compress'='SNAPPY')
AS SELECT * FROM raw_cdr WHERE dt='2026-11-16';

CREATE TABLE IF NOT EXISTS cdr_parquet_snappy
STORED AS PARQUET TBLPROPERTIES ('parquet.compression'='SNAPPY')
AS SELECT * FROM raw_cdr WHERE dt='2026-11-16';

CREATE TABLE IF NOT EXISTS cdr_parquet_zstd
STORED AS PARQUET TBLPROPERTIES ('parquet.compression'='ZSTD')
AS SELECT * FROM raw_cdr WHERE dt='2026-11-16';

-- Compare on-disk footprint (run from shell): hdfs dfs -du -h /warehouse/telecom.db/cdr_*
-- Predicate pushdown / column pruning benchmark query (touches 2 of 9 columns)
SELECT circle, SUM(bytes_used) AS total_bytes
FROM cdr_orc_snappy
WHERE call_type = 'DATA' AND charge_inr > 5
GROUP BY circle;

-- Inspect ORC metadata (run from shell): hive --orcfiledump <file>
SET hive.optimize.index.filter=true;
SET hive.orc.splits.include.file.footer=true;
SET parquet.filter.dictionary=true;
