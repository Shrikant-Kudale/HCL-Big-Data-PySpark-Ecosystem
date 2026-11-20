"""
Day-05: Array & Map transformations: explode, posexplode, higher-order functions.
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("day05-explode-transformations").getOrCreate()

df = spark.createDataFrame([
    ("O1", ["A100", "B200", "C300"], {"channel": "app", "coupon": "DIWALI"}, [120.0, 80.5, 45.0]),
    ("O2", [], {"channel": "web"}, []),
    ("O3", None, None, None),
], "order_id string, skus array<string>, attrs map<string,string>, prices array<double>")

print("explode drops empty/null arrays:")
df.select("order_id", F.explode("skus").alias("sku")).show()

print("explode_outer keeps them:")
df.select("order_id", F.explode_outer("skus").alias("sku")).show()

print("posexplode gives the element position:")
df.select("order_id", F.posexplode("skus").alias("pos", "sku")).show()

print("map explode -> key/value rows:")
df.select("order_id", F.explode_outer("attrs").alias("attr_key", "attr_value")).show()

print("higher-order functions run in the JVM, no Python UDF needed:")
(df.select(
    "order_id",
    F.size("prices").alias("n_items"),
    F.aggregate("prices", F.lit(0.0), lambda acc, x: acc + x).alias("total"),
    F.transform("prices", lambda p: F.round(p * 1.18, 2)).alias("prices_with_gst"),
    F.filter("prices", lambda p: p > 50).alias("premium_prices"),
    F.array_contains("skus", "B200").alias("has_b200"),
    F.map_keys("attrs").alias("attr_names"),
).show(truncate=False))

print("zip two arrays and explode together:")
(df.where(F.size("skus") > 0)
   .select("order_id", F.explode(F.arrays_zip("skus", "prices")).alias("z"))
   .select("order_id", F.col("z.skus").alias("sku"), F.col("z.prices").alias("price"))
   .show())
spark.stop()
