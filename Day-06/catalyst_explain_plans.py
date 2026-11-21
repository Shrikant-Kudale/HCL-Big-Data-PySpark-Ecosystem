"""
Day-06: Inspect Catalyst logical/physical plans and Tungsten whole-stage codegen.
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("day06-catalyst-explain")
         .config("spark.sql.codegen.wholeStage", "true")
         .config("spark.sql.cbo.enabled", "true")
         .config("spark.sql.statistics.histogram.enabled", "true")
         .getOrCreate())

txns = spark.range(0, 5_000_000).select(
    F.col("id").alias("txn_id"),
    (F.col("id") % 10000).alias("customer_id"),
    F.round(F.rand(7) * 5000, 2).alias("amount"),
    F.when(F.col("id") % 3 == 0, "UPI").when(F.col("id") % 3 == 1, "CARD").otherwise("NETBANKING").alias("channel"),
)
customers = spark.range(0, 10000).select(
    F.col("id").alias("customer_id"),
    F.when(F.col("id") % 4 == 0, "PREMIUM").otherwise("MASS").alias("segment"))

query = (txns.join(customers, "customer_id")
             .filter((F.col("amount") > 1000) & (F.col("segment") == "PREMIUM"))
             .groupBy("channel").agg(F.sum("amount").alias("revenue"), F.count("*").alias("txn_count")))

print("== simple (physical only) =="); query.explain()
print("== extended (parsed, analyzed, optimized, physical) =="); query.explain(mode="extended")
print("== formatted (operator tree + details) =="); query.explain(mode="formatted")
print("== codegen (generated Java for whole-stage subtrees) =="); query.explain(mode="codegen")
print("== cost (CBO statistics) =="); query.explain(mode="cost")

# Predicate pushdown & column pruning proof on Parquet
txns.write.mode("overwrite").parquet("/tmp/day06/txns_parquet")
pruned = spark.read.parquet("/tmp/day06/txns_parquet").filter("amount > 4900").select("customer_id", "amount")
pruned.explain(mode="formatted")   # look for PushedFilters: [IsNotNull(amount), GreaterThan(amount,4900.0)] and ReadSchema with 2 columns

# Compare: a UDF filter blocks pushdown
from pyspark.sql.functions import udf
is_big = udf(lambda a: a is not None and a > 4900, "boolean")
spark.read.parquet("/tmp/day06/txns_parquet").filter(is_big("amount")).explain(mode="formatted")  # no PushedFilters
spark.stop()
