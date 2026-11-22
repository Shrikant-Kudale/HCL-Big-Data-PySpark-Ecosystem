"""
Day-07: Enable and observe Adaptive Query Execution (coalesce, skew join, runtime join switch).
"""
from pyspark.sql import SparkSession, functions as F


def build_spark():
    return (SparkSession.builder.appName("day07-aqe")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "2000")
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
            .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1m")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
            .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
            .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "64m")
            .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
            .config("spark.sql.shuffle.partitions", "2000")
            .getOrCreate())


if __name__ == "__main__":
    spark = build_spark()

    facts = (spark.range(0, 50_000_000)
             .select((F.col("id") % 2_000_000).alias("customer_id"), F.rand(1).alias("amount")))
    # After the filter the dimension is tiny, but static stats cannot know it: AQE converts SMJ -> BHJ at runtime
    customers = (spark.range(0, 2_000_000)
                 .select(F.col("id").alias("customer_id"), (F.col("id") % 1000).alias("bucket"))
                 .filter(F.col("bucket") == 7))

    agg = (facts.join(customers, "customer_id")
                .groupBy("bucket").agg(F.sum("amount").alias("total")))
    agg.collect()                              # run first so the final adaptive plan is materialised
    agg.explain(mode="formatted")              # look for AdaptiveSparkPlan isFinalPlan=true, AQEShuffleRead coalesced

    # Coalescing demo: 2000 initial shuffle partitions collapse to a handful after a small aggregation
    small = facts.groupBy((F.col("customer_id") % 10).alias("k")).count()
    small.collect()
    print(small.rdd.getNumPartitions())
    spark.stop()
