"""
Day-04: Low-level, fault-tolerant RDD log parsing.
Log format (NOC syslog style):
2026-11-19T10:00:01Z host=bts-pn-0412 level=ERROR code=E1042 latency_ms=842 msg="radio link failure"
"""
import re
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession

LINE_RE = re.compile(
    r'^(?P<ts>\S+)\s+host=(?P<host>\S+)\s+level=(?P<level>[A-Z]+)\s+code=(?P<code>\S+)\s+'
    r'latency_ms=(?P<latency>\d+)\s+msg="(?P<msg>.*)"$'
)


def parse_line(line, bad_counter):
    m = LINE_RE.match(line)
    if not m:
        bad_counter.add(1)
        return None
    d = m.groupdict()
    return (d["host"], d["level"], d["code"], int(d["latency"]), d["ts"])


def main(path):
    spark = SparkSession.builder.appName("day04-rdd-log-parser").getOrCreate()
    sc = spark.sparkContext
    sc.setCheckpointDir("hdfs:///tmp/checkpoints/day04")

    bad_lines = sc.accumulator(0)
    raw = sc.textFile(path, minPartitions=8)                       # narrow: input
    parsed = (raw.map(lambda l: parse_line(l, bad_lines))           # narrow
                 .filter(lambda r: r is not None)                  # narrow
                 .persist(StorageLevel.MEMORY_AND_DISK))

    total = parsed.count()                                          # ACTION 1 -> job 0
    print(f"parsed={total} malformed={bad_lines.value}")            # accumulator valid after the action

    # Wide: reduceByKey does a map-side combine -> far less shuffle than groupByKey
    errors_by_host = (parsed.filter(lambda r: r[1] == "ERROR")
                            .map(lambda r: (r[0], 1))
                            .reduceByKey(lambda a, b: a + b))
    print("Top error hosts:", errors_by_host.takeOrdered(5, key=lambda kv: -kv[1]))

    # aggregateByKey: (count, sum, max) latency per error code in one shuffle
    zero = (0, 0, 0)
    seq = lambda acc, v: (acc[0] + 1, acc[1] + v, max(acc[2], v))
    comb = lambda a, b: (a[0] + b[0], a[1] + b[1], max(a[2], b[2]))
    latency_stats = (parsed.map(lambda r: (r[2], r[3]))
                           .aggregateByKey(zero, seq, comb)
                           .mapValues(lambda t: {"count": t[0], "avg_ms": round(t[1] / t[0], 2), "max_ms": t[2]}))
    for code, stats in latency_stats.collect():
        print(code, stats)

    # Anti-pattern kept for comparison only: groupByKey ships every value across the network
    _ = parsed.map(lambda r: (r[0], r[3])).groupByKey().mapValues(lambda it: (lambda vals: sum(vals) / len(vals))(list(it)))

    print(errors_by_host.toDebugString().decode("utf-8"))           # lineage with shuffle boundary

    errors_by_host.checkpoint()                                     # truncate lineage for long-running chains
    errors_by_host.count()
    errors_by_host.saveAsTextFile(f"hdfs:///data/telecom/curated/noc_errors_by_host/run_{sc.applicationId}")

    parsed.unpersist()
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/telecom/raw/noc_logs/dt=2026-11-19")
