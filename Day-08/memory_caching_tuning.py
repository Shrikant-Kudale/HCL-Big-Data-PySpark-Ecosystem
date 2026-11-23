"""
Day-08: Persistence levels, cache materialization, eviction behaviour and memory-safe patterns.
"""
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F


def timed(label, fn):
    start = time.time()
    result = fn()
    print(f"{label}: {time.time() - start:.2f}s")
    return result


def main():
    spark = (SparkSession.builder.appName("day08-memory-caching")
             .config("spark.memory.fraction", "0.6")
             .config("spark.memory.storageFraction", "0.5")
             .config("spark.sql.inMemoryColumnarStorage.compressed", "true")
             .config("spark.sql.inMemoryColumnarStorage.batchSize", "20000")
             .getOrCreate())

    base = (spark.range(0, 60_000_000)
            .select((F.col("id") % 100000).alias("customer_id"),
                    (F.rand(5) * 1000).alias("amount"),
                    (F.col("id") % 24).alias("hour")))

    enriched = (base.withColumn("amount_bucket", F.floor(F.col("amount") / 100))
                    .filter(F.col("amount") > 10))            # expensive upstream transformations

    # Without cache every action recomputes the lineage
    timed("count #1 (cold)", lambda: enriched.count())
    timed("count #2 (recomputed)", lambda: enriched.count())

    # MEMORY_AND_DISK: partitions that do not fit in storage memory spill to disk instead of being recomputed
    enriched.persist(StorageLevel.MEMORY_AND_DISK)
    timed("materialize cache", lambda: enriched.count())
    timed("count #3 (cached)", lambda: enriched.count())
    timed("agg by hour (cached)", lambda: enriched.groupBy("hour").agg(F.sum("amount")).collect())
    print("is cached:", enriched.is_cached, "| level:", enriched.storageLevel)

    # SQL-level cache with eager materialization and a named view
    enriched.createOrReplaceTempView("enriched")
    spark.sql("CACHE TABLE enriched_hot OPTIONS ('storageLevel'='MEMORY_AND_DISK') "
              "SELECT customer_id, SUM(amount) AS total FROM enriched GROUP BY customer_id")
    spark.sql("SELECT COUNT(*) FROM enriched_hot").show()
    spark.sql("UNCACHE TABLE enriched_hot")

    # Always release memory when a reuse window is over
    enriched.unpersist(blocking=True)

    # Memory-safe alternative to collect_list on skewed keys: bounded sampling per key
    top_w = Window.partitionBy("customer_id").orderBy(F.desc("amount"))
    bounded = base.withColumn("rn", F.row_number().over(top_w)).filter(F.col("rn") <= 5)
    bounded.groupBy("customer_id").agg(F.collect_list("amount").alias("top5")).limit(3).show(truncate=False)

    # Checkpoint to cut a very long lineage and release memory pressure
    spark.sparkContext.setCheckpointDir("hdfs:///tmp/checkpoints/day08")
    base.limit(1000).checkpoint(eager=True).count()
    spark.stop()


if __name__ == "__main__":
    main()
