"""
Day-07: Detect and eliminate join skew with key salting restricted to hot keys.
"""
from pyspark.sql import SparkSession, functions as F

SALT_BUCKETS = 16
HOT_KEY_THRESHOLD_RATIO = 0.01     # a key owning >1% of rows is treated as hot


def detect_hot_keys(df, key, ratio=HOT_KEY_THRESHOLD_RATIO, sample_fraction=0.05):
    sample = df.sample(False, sample_fraction, seed=11)
    total = sample.count()
    hot = (sample.groupBy(key).count()
                 .filter(F.col("count") > total * ratio)
                 .select(key).rdd.flatMap(lambda r: r).collect())
    return hot


def salted_join(fact, dim, key, hot_keys, salts=SALT_BUCKETS):
    """Salt only hot keys: fact rows get a random salt, dim rows for hot keys are replicated across all salts."""
    fact_s = fact.withColumn(
        "salt",
        F.when(F.col(key).isin(hot_keys), (F.rand(5) * salts).cast("int")).otherwise(F.lit(0)))
    dim_s = (dim
             .withColumn("salt_arr",
                         F.when(F.col(key).isin(hot_keys), F.sequence(F.lit(0), F.lit(salts - 1)))
                          .otherwise(F.array(F.lit(0))))
             .withColumn("salt", F.explode("salt_arr")).drop("salt_arr"))
    return fact_s.join(dim_s, [key, "salt"], "inner").drop("salt")


def main():
    spark = (SparkSession.builder.appName("day07-skew-salting")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", "200").getOrCreate())

    # Synthetic skew: 40% of events belong to one enterprise subscriber, 10% have NULL
    events = (spark.range(0, 30_000_000)
              .withColumn("r", F.rand(3))
              .withColumn("subscriber_id",
                          F.when(F.col("r") < 0.40, F.lit(999999))
                           .when(F.col("r") < 0.50, F.lit(None).cast("long"))
                           .otherwise((F.rand(9) * 500000).cast("long")))
              .withColumn("bytes", (F.rand(4) * 1_000_000).cast("long")).drop("r"))
    subs = spark.range(0, 500000).select(F.col("id").alias("subscriber_id"),
                                          F.concat(F.lit("SUB-"), F.col("id")).alias("name"))
    subs = subs.unionByName(spark.createDataFrame([(999999, "ENTERPRISE-APN")], "subscriber_id long, name string"))

    print(events.groupBy("subscriber_id").count().orderBy(F.desc("count")).limit(5).collect())

    clean_events = events.filter(F.col("subscriber_id").isNotNull())          # NULL keys never match; drop before shuffling
    hot = detect_hot_keys(clean_events, "subscriber_id")
    print("hot keys:", hot)

    joined = salted_join(clean_events, subs, "subscriber_id", hot)
    result = joined.groupBy("name").agg(F.sum("bytes").alias("total_bytes")).orderBy(F.desc("total_bytes"))
    result.show(5, truncate=False)

    # Two-phase aggregation alternative for skewed groupBy: partial agg on (key, salt), then final agg on key
    two_phase = (clean_events
                 .withColumn("salt", (F.rand(2) * SALT_BUCKETS).cast("int"))
                 .groupBy("subscriber_id", "salt").agg(F.sum("bytes").alias("partial_bytes"))
                 .groupBy("subscriber_id").agg(F.sum("partial_bytes").alias("total_bytes")))
    two_phase.orderBy(F.desc("total_bytes")).show(5)
    spark.stop()


if __name__ == "__main__":
    main()
