-- Day-10: Delta Lake maintenance, time travel and table properties (Spark SQL)

-- Table creation with governance properties
CREATE TABLE IF NOT EXISTS bank.silver_transactions (
  txn_id STRING, customer_id BIGINT, merchant STRING, amount DECIMAL(12,2),
  txn_ts TIMESTAMP, txn_date DATE, channel STRING
)
USING DELTA
PARTITIONED BY (txn_date)
LOCATION 'hdfs:///lakehouse/bank/silver/transactions'
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true',
  'delta.enableDeletionVectors'      = 'true',
  'delta.logRetentionDuration'       = 'interval 30 days',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.checkpointInterval'         = '10'
);

-- Data quality constraints enforced on every write
ALTER TABLE bank.silver_transactions ADD CONSTRAINT positive_amount CHECK (amount > 0);
ALTER TABLE bank.silver_transactions ADD CONSTRAINT valid_channel CHECK (channel IN ('CARD','UPI','NETBANKING'));

-- File compaction + multi-dimensional clustering for data skipping
OPTIMIZE bank.silver_transactions WHERE txn_date >= current_date() - INTERVAL 7 DAYS
ZORDER BY (customer_id, merchant);

-- Time travel
SELECT COUNT(*) FROM bank.silver_transactions VERSION AS OF 12;
SELECT COUNT(*) FROM bank.silver_transactions TIMESTAMP AS OF '2026-11-24 23:59:59';

-- Compare versions to investigate a regression
SELECT n.txn_id, n.amount AS new_amount, o.amount AS old_amount
FROM bank.silver_transactions n
JOIN bank.silver_transactions VERSION AS OF 12 o ON n.txn_id = o.txn_id
WHERE n.amount <> o.amount;

-- Audit trail and rollback
DESCRIBE HISTORY bank.silver_transactions LIMIT 20;
RESTORE TABLE bank.silver_transactions TO VERSION AS OF 12;

-- Physical details and file statistics
DESCRIBE DETAIL bank.silver_transactions;

-- Reclaim storage (preview first)
VACUUM bank.silver_transactions RETAIN 168 HOURS DRY RUN;
VACUUM bank.silver_transactions RETAIN 168 HOURS;

-- GDPR/DPDP erasure request
DELETE FROM bank.silver_transactions WHERE customer_id = 1042;
REORG TABLE bank.silver_transactions APPLY (PURGE);

-- Change Data Feed for downstream incremental consumers
ALTER TABLE bank.silver_transactions SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
SELECT * FROM table_changes('bank.silver_transactions', 13, 20) WHERE _change_type IN ('insert','update_postimage');
