#!/usr/bin/env bash
# Day-03: HBase table creation with pre-splits matching the 16 salt buckets, plus operational commands.
set -euo pipefail

hbase shell -n <<'HBASE'
create 'customer_txn', {NAME => 't', VERSIONS => 1, COMPRESSION => 'SNAPPY', BLOOMFILTER => 'ROW', TTL => 34560000}, SPLITS => ['01','02','03','04','05','06','07','08','09','10','11','12','13','14','15']
describe 'customer_txn'
put 'customer_txn', '05|000000001001|9223372036854775807', 't:amount', '199.00'
get 'customer_txn', '05|000000001001|9223372036854775807'
scan 'customer_txn', {STARTROW => '05|000000001001|', STOPROW => '05|000000001001}', LIMIT => 10, COLUMNS => ['t:amount']}
count 'customer_txn', INTERVAL => 100000, CACHE => 1000
status 'detailed'
balance_switch true
major_compact 'customer_txn'
HBASE
