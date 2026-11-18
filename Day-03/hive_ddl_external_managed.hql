-- Day-03: External raw layer vs managed curated layer
CREATE DATABASE IF NOT EXISTS telecom
COMMENT 'HCLTech telecom analytics warehouse'
LOCATION '/warehouse/telecom.db';

USE telecom;

-- EXTERNAL: dropping this table never deletes the landing files
CREATE EXTERNAL TABLE IF NOT EXISTS raw_cdr (
  cdr_id        STRING,
  msisdn        STRING,
  call_type     STRING,
  start_ts      TIMESTAMP,
  duration_sec  INT,
  bytes_used    BIGINT,
  cell_id       STRING,
  circle        STRING,
  charge_inr    DECIMAL(10,2)
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/telecom/raw/cdr'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Register partitions written by the ingestion jobs
MSCK REPAIR TABLE raw_cdr;
-- or explicitly (cheaper on huge tables):
ALTER TABLE raw_cdr ADD IF NOT EXISTS PARTITION (dt='2026-11-16')
LOCATION '/data/telecom/raw/cdr/dt=2026-11-16';

-- MANAGED transactional ORC mart (Hive owns the data)
CREATE TABLE IF NOT EXISTS dim_customer (
  customer_id   BIGINT,
  msisdn        STRING,
  plan_code     STRING,
  circle        STRING,
  activation_dt DATE,
  segment       STRING
)
STORED AS ORC
TBLPROPERTIES ('transactional'='true', 'orc.compress'='ZLIB');

-- Convert a managed table to external without touching data
ALTER TABLE dim_customer SET TBLPROPERTIES ('EXTERNAL'='TRUE');
ALTER TABLE dim_customer SET TBLPROPERTIES ('EXTERNAL'='FALSE');

DESCRIBE FORMATTED raw_cdr;
SHOW PARTITIONS raw_cdr;
