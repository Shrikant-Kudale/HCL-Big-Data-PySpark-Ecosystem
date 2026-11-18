"""
Day-03: HBase row-key design for low-latency customer transaction lookups.
Key = <2-digit salt>|<zero-padded customer_id>|<reverse timestamp>
Dependencies: pip install happybase (needs HBase Thrift server on port 9090)
"""
import hashlib
import time
from datetime import datetime, timezone

import happybase

SALT_BUCKETS = 16
MAX_LONG = 9223372036854775807
TABLE = b"customer_txn"


def salt_for(customer_id: int) -> str:
    digest = hashlib.md5(str(customer_id).encode()).hexdigest()
    return f"{int(digest[:8], 16) % SALT_BUCKETS:02d}"


def customer_prefix(customer_id: int) -> bytes:
    return f"{salt_for(customer_id)}|{customer_id:012d}|".encode()


def build_row_key(customer_id: int, event_ts_ms: int) -> bytes:
    reverse_ts = MAX_LONG - event_ts_ms
    return customer_prefix(customer_id) + f"{reverse_ts:019d}".encode()


def ensure_table(conn: happybase.Connection):
    if TABLE in conn.tables():
        return
    conn.create_table(
        TABLE,
        {"t": dict(max_versions=1, compression="SNAPPY", bloomfilter="ROW", time_to_live=60 * 60 * 24 * 400)},
    )


def put_transactions(table: happybase.Table, txns: list):
    with table.batch(batch_size=1000) as batch:
        for t in txns:
            key = build_row_key(t["customer_id"], t["ts_ms"])
            batch.put(key, {
                b"t:amount": str(t["amount"]).encode(),
                b"t:merchant": t["merchant"].encode(),
                b"t:channel": t["channel"].encode(),
                b"t:status": t["status"].encode(),
            })


def latest_transactions(table: happybase.Table, customer_id: int, limit: int = 50):
    prefix = customer_prefix(customer_id)
    results = []
    for key, data in table.scan(row_prefix=prefix, limit=limit, columns=[b"t:amount", b"t:merchant", b"t:status"]):
        reverse_ts = int(key.decode().rsplit("|", 1)[1])
        ts = datetime.fromtimestamp((MAX_LONG - reverse_ts) / 1000, tz=timezone.utc)
        results.append({
            "ts": ts.isoformat(),
            "amount": float(data[b"t:amount"]),
            "merchant": data[b"t:merchant"].decode(),
            "status": data[b"t:status"].decode(),
        })
    return results


if __name__ == "__main__":
    connection = happybase.Connection("hbase-thrift.hcl-bigdata.local", port=9090, timeout=5000)
    ensure_table(connection)
    tbl = connection.table(TABLE)
    now_ms = int(time.time() * 1000)
    sample = [
        {"customer_id": 1001, "ts_ms": now_ms - i * 60000, "amount": 250.0 + i, "merchant": "BigBasket",
         "channel": "UPI", "status": "SUCCESS"} for i in range(5)
    ]
    put_transactions(tbl, sample)
    for row in latest_transactions(tbl, 1001, limit=3):
        print(row)
    connection.close()
