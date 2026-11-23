"""
Day-08: Partition sizing, repartition vs coalesce, and controlled output file layout.
"""
import math
import sys

from pyspark.sql import SparkSession, functions as F

TARGET_PARTITION_MB = 192


def dir_size_bytes(spark, path):
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(hadoop_path).getLength()


def recommended_partitions(size_bytes, total_cores, target_mb=TARGET_PARTITION_MB):
    by_size = max(1, math.ceil(size_bytes / (target_mb * 1024 * 1024)))
    by_cores = total_cores * 3                       # 2-4 waves of tasks per core
    return max(by_size, by_cores)


def main(input_path, output_path):
    spark = SparkSession.builder.appName("day08-partition-tuning").getOrCreate()
    total_cores = int(spark.conf.get("spark.executor.instances", "20")) * int(spark.conf.get("spark.executor.cores", "4"))

    df = spark.read.parquet(input_path)
    size = dir_size_bytes(spark, input_path)
    target = recommended_partitions(size, total_cores)
    print(f"input={size / 1024 ** 3:.2f} GiB current_partitions={df.rdd.getNumPartitions()} recommended={target}")

    # Heavy filter leaves little data per partition -> reduce partitions WITHOUT a shuffle
    filtered = df.filter(F.col("call_type") == "DATA")
    compacted = filtered.coalesce(max(1, target // 8))

    # Skew or key-based layout requires a shuffle: repartition by key spreads load evenly
    balanced = df.repartition(target, "customer_id")

    # Range partition for sorted output with predictable file sizes
    ranged = df.repartitionByRange(target, "start_ts")

    # Output layout: partition directories + bounded file size, avoiding the small-file problem
    (balanced.repartition("circle")                                   # one task group per circle directory
             .write.mode("overwrite")
             .option("maxRecordsPerFile", 5_000_000)
             .option("compression", "zstd")
             .partitionBy("circle")
             .parquet(output_path))

    print("coalesced:", compacted.rdd.getNumPartitions(), "| balanced:", balanced.rdd.getNumPartitions(),
          "| range:", ranged.rdd.getNumPartitions())
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/telecom/curated/cdr_parquet",
         sys.argv[2] if len(sys.argv) > 2 else "hdfs:///data/telecom/marts/cdr_by_circle")
