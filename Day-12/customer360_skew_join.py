"""
Day-12: Skew-optimised Customer-360 build joining telecom usage, banking activity and dimensions.
Strategy: broadcast tiny dims, drop NULL keys, two-phase salted aggregation for hot keys, AQE for residual skew.
"""
import sys

from pyspark.sql import functions as F

from common_config import build_spark, load_config


def detect_hot_keys(df, key, ratio, fraction=0.05):
    sample = df.sample(False, fraction, seed=13)
    total = max(sample.count(), 1)
    return [r[0] for r in sample.groupBy(key).count().filter(F.col("count") > total * ratio).select(key).collect()]


def aggregate_usage(cdr, hot_keys, buckets):
    """Two-phase aggregation: hot keys are spread over `buckets` partial groups, then merged."""
    salted = cdr.withColumn(
        "_salt", F.when(F.col("customer_id").isin(hot_keys), (F.rand(17) * buckets).cast("int")).otherwise(F.lit(0))
        if hot_keys else F.lit(0))
    partial = (salted.groupBy("customer_id", "_salt")
               .agg(F.count("*").alias("cdr_events"),
                    F.sum(F.when(F.col("call_type") == "VOICE", F.col("duration_sec"))).alias("voice_sec"),
                    F.sum(F.when(F.col("call_type") == "DATA", F.col("bytes_used"))).alias("data_bytes"),
                    F.sum("charge_inr").alias("telecom_spend")))
    return (partial.groupBy("customer_id")
            .agg(F.sum("cdr_events").alias("cdr_events"), F.sum("voice_sec").alias("voice_sec"),
                 F.sum("data_bytes").alias("data_bytes"), F.sum("telecom_spend").alias("telecom_spend")))


def main(run_date):
    cfg = load_config()
    spark = build_spark("day12-customer360")
    t = cfg["tables"]
    buckets, ratio = cfg["skew"]["salt_buckets"], cfg["skew"]["hot_key_ratio"]

    cdr = (spark.read.format("delta").load(t["silver_cdr"]).filter(F.col("event_date") == run_date)
           .filter(F.col("customer_id").isNotNull()))          # NULL keys never join; remove before any shuffle
    pay = (spark.read.format("delta").load(t["silver_payments"]).filter(F.col("event_date") == run_date)
           .filter(F.col("customer_id").isNotNull()))
    customers = spark.read.format("delta").load(t["customer_dim"])
    plans = spark.read.format("delta").load(t["rate_plan_dim"])

    hot = detect_hot_keys(cdr, "customer_id", ratio)
    print("hot customer keys (enterprise / shared SIM pools):", hot)
    usage = aggregate_usage(cdr, hot, buckets)                  # grain: one row per customer -> joins are now skew-free

    spending = (pay.groupBy("customer_id")
                .agg(F.count("*").alias("txn_count"), F.sum("amount").alias("bank_spend"),
                     F.max("amount").alias("max_txn"),
                     F.countDistinct("device_id").alias("distinct_devices"),
                     F.countDistinct("country").alias("distinct_countries")))

    c360 = (customers.join(F.broadcast(plans), "plan_code", "left")          # tiny dimension -> broadcast hash join
            .join(usage, "customer_id", "left")
            .join(spending, "customer_id", "left")
            .withColumn("run_date", F.lit(run_date).cast("date"))
            .withColumn("msisdn_hash", F.sha2(F.concat_ws("|", F.col("msisdn"), F.lit(cfg["privacy"]["hash_salt_secret"])), 256))
            .drop("msisdn")
            .fillna({"cdr_events": 0, "txn_count": 0, "telecom_spend": 0.0, "bank_spend": 0.0})
            .withColumn("combined_value_score",
                        F.round(F.log1p(F.col("telecom_spend") + F.col("bank_spend").cast("double")) * 10, 2)))

    (c360.write.format("delta").mode("overwrite")
         .option("replaceWhere", f"run_date = '{run_date}'")
         .partitionBy("run_date").save(t["gold_customer360"]))
    c360.explain(mode="formatted")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2026-11-27")
