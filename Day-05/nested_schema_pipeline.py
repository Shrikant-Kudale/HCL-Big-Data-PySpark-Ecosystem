"""
Day-05: Explicit StructType schema enforcement + PERMISSIVE corrupt-record quarantine + Spark 4 VARIANT.
"""
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, MapType, StringType,
                               StructField, StructType, TimestampType)

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("event_ts", TimestampType(), True),
    StructField("customer", StructType([
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("address", StructType([
            StructField("city", StringType(), True),
            StructField("pincode", StringType(), True),
        ]), True),
    ]), True),
    StructField("items", ArrayType(StructType([
        StructField("sku", StringType(), True),
        StructField("qty", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
    ])), True),
    StructField("attributes", MapType(StringType(), StringType()), True),
    StructField("payload", StringType(), True),                 # raw JSON string, parsed into VARIANT below
    StructField("_corrupt_record", StringType(), True),
])


def main(path, out_base):
    spark = (SparkSession.builder.appName("day05-nested-schema-pipeline")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())

    raw = (spark.read.schema(ORDER_SCHEMA)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
           .json(path)
           .cache())                                            # required: Spark disallows queries on only the corrupt column otherwise

    quarantine = raw.filter(F.col("_corrupt_record").isNotNull()).select("_corrupt_record")
    good = raw.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    # VARIANT: schema-free semi-structured column (Spark 4.0+)
    good = good.withColumn("payload_v", F.parse_json(F.col("payload")))
    good = (good
            .withColumn("device", F.variant_get("payload_v", "$.device.type", "string"))
            .withColumn("coupon_pct", F.try_variant_get("payload_v", "$.promo.pct", "int"))
            .drop("payload", "payload_v"))

    flat = (good
            .select("order_id", "event_ts",
                    F.col("customer.customer_id").alias("customer_id"),
                    F.col("customer.address.city").alias("city"),
                    F.col("attributes")["channel"].alias("channel"),
                    "device", "coupon_pct", "items")
            .select("*", F.posexplode_outer("items").alias("line_no", "item"))     # keeps orders without items
            .select("order_id", "event_ts", "customer_id", "city", "channel", "device", "coupon_pct",
                    (F.col("line_no") + 1).alias("line_no"),
                    F.col("item.sku").alias("sku"),
                    F.coalesce(F.col("item.qty"), F.lit(0)).alias("qty"),
                    F.coalesce(F.col("item.unit_price"), F.lit(0.0)).alias("unit_price"))
            .withColumn("line_amount", F.round(F.col("qty") * F.col("unit_price") *
                                              (1 - F.coalesce(F.col("coupon_pct"), F.lit(0)) / 100.0), 2)))

    flat.write.mode("overwrite").partitionBy("city").parquet(f"{out_base}/order_lines")
    quarantine.write.mode("overwrite").json(f"{out_base}/quarantine_orders")
    flat.printSchema()
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/retail/raw/orders/dt=2026-11-20",
         sys.argv[2] if len(sys.argv) > 2 else "hdfs:///data/retail/curated")
