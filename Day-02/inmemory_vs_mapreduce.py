"""
Day-02: Same log-frequency logic as the Hadoop Streaming job, expressed in PySpark.
Shows how reduceByKey performs map-side combine (the Spark analogue of a Combiner)
and how the DataFrame API lets Catalyst choose a partial + final hash aggregation.
"""
import sys
from pyspark.sql import SparkSession, functions as F


def rdd_version(spark, path):
    sc = spark.sparkContext
    malformed = sc.accumulator(0)

    def to_pairs(line):
        parts = line.split(",")
        if len(parts) != 6 or not parts[4].isdigit():
            malformed.add(1)
            return []
        status, url = parts[4], parts[3].split("?", 1)[0]
        return [("STATUS_" + status, 1), ("CLASS_" + status[0] + "xx", 1), ("URL_" + url, 1)]

    header = sc.textFile(path).first()
    counts = (sc.textFile(path)
                .filter(lambda l: l != header)
                .flatMap(to_pairs)
                .reduceByKey(lambda a, b: a + b, numPartitions=24))  # map-side combine happens automatically
    return counts, malformed


def dataframe_version(spark, path):
    logs = spark.read.option("header", True).csv(path)
    return (logs.filter(F.col("status").rlike("^[0-9]{3}$"))
                .select(
                    F.col("status"),
                    F.substring("status", 1, 1).alias("status_class"),
                    F.split("url", r"\?").getItem(0).alias("path"))
                .groupBy("status").count())


if __name__ == "__main__":
    input_path = sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/bank/raw/access_logs/dt=2026-11-17"
    spark = (SparkSession.builder.appName("day02-inmemory-vs-mapreduce")
             .config("spark.sql.shuffle.partitions", "24").getOrCreate())

    rdd_counts, bad = rdd_version(spark, input_path)
    for key, value in rdd_counts.takeOrdered(20, key=lambda kv: -kv[1]):
        print(f"{key}\t{value}")
    print("Malformed lines:", bad.value)

    df = dataframe_version(spark, input_path)
    df.explain(mode="formatted")   # note HashAggregate(partial) -> Exchange -> HashAggregate(final)
    df.orderBy(F.desc("count")).show(20, truncate=False)
    spark.stop()
