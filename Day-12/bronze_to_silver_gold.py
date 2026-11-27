"""
Day-12: Streaming Bronze -> Silver (validate, dedup, MERGE, quarantine) and Gold 5-minute payment KPIs.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (DecimalType, DoubleType, LongType, StringType, StructField, StructType, TimestampType)

from common_config import build_spark, load_config

PAYMENT_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("customer_id", LongType()),
    StructField("merchant", StringType()), StructField("category", StringType()),
    StructField("channel", StringType()), StructField("amount", DoubleType()),
    StructField("country", StringType()), StructField("device_id", StringType()),
    StructField("event_ts", TimestampType()),
])
CDR_SCHEMA = StructType([
    StructField("cdr_id", StringType()), StructField("customer_id", LongType()),
    StructField("msisdn", StringType()), StructField("call_type", StringType()),
    StructField("duration_sec", LongType()), StructField("bytes_used", LongType()),
    StructField("cell_id", StringType()), StructField("circle", StringType()),
    StructField("charge_inr", DoubleType()), StructField("event_ts", TimestampType()),
])


def merge_into(table_path, key_cols):
    cond = " AND ".join(f"t.{c} = s.{c}" for c in key_cols)

    def _upsert(batch_df, batch_id):
        spark = batch_df.sparkSession
        if not DeltaTable.isDeltaTable(spark, table_path):
            batch_df.limit(0).write.format("delta").mode("overwrite").save(table_path)
        (DeltaTable.forPath(spark, table_path).alias("t")
            .merge(batch_df.alias("s"), cond)
            .whenNotMatchedInsertAll().execute())      # insert-only keeps the Silver table a clean append-only stream source
    return _upsert


def parse_payments(bronze):
    parsed = bronze.select("offset", "partition", F.from_json("raw_payload", PAYMENT_SCHEMA).alias("p"), "raw_payload", "ingest_ts").select("p.*", "raw_payload", "ingest_ts")
    valid = (F.col("event_id").isNotNull() & F.col("customer_id").isNotNull() &
             F.col("event_ts").isNotNull() & (F.col("amount") > 0))
    return parsed, valid


def parse_cdr(bronze):
    parsed = bronze.select(F.from_json("raw_payload", CDR_SCHEMA).alias("c"), "raw_payload", "ingest_ts").select("c.*", "raw_payload", "ingest_ts")
    valid = (F.col("cdr_id").isNotNull() & F.col("customer_id").isNotNull() &
             F.col("event_ts").isNotNull() & F.col("call_type").isin("VOICE", "DATA", "SMS"))
    return parsed, valid


def main():
    cfg = load_config()
    spark = build_spark("day12-bronze-to-silver-gold", streaming=True)
    ckpt = cfg["platform"]["checkpoint_root"]

    # ---------- Payments: Bronze -> Silver ----------
    pay_bronze = spark.readStream.format("delta").load(cfg["tables"]["bronze_payments"])
    pay_parsed, pay_valid = parse_payments(pay_bronze)

    pay_quarantine = (pay_parsed.filter(~pay_valid).select(F.lit("payments").alias("source"), "raw_payload", "ingest_ts"))
    q_pay_bad = (pay_quarantine.writeStream.format("delta").outputMode("append")
                 .option("checkpointLocation", f"{ckpt}/quarantine_payments")
                 .start(cfg["tables"]["quarantine"]))

    pay_clean = (pay_parsed.filter(pay_valid).drop("raw_payload")
                 .withColumn("amount", F.col("amount").cast(DecimalType(14, 2)))
                 .withColumn("event_date", F.to_date("event_ts"))
                 .withWatermark("event_ts", cfg["streaming"]["dedup_window"])
                 .dropDuplicatesWithinWatermark(["event_id"]))

    q_pay_silver = (pay_clean.writeStream.foreachBatch(merge_into(cfg["tables"]["silver_payments"], ["event_id"]))
                    .option("checkpointLocation", f"{ckpt}/silver_payments")
                    .trigger(processingTime=cfg["streaming"]["trigger_silver"]).queryName("silver_payments").start())

    # ---------- CDR: Bronze -> Silver ----------
    cdr_bronze = spark.readStream.format("delta").load(cfg["tables"]["bronze_cdr"])
    cdr_parsed, cdr_valid = parse_cdr(cdr_bronze)
    cdr_clean = (cdr_parsed.filter(cdr_valid).drop("raw_payload")
                 .withColumn("event_date", F.to_date("event_ts"))
                 .withWatermark("event_ts", cfg["streaming"]["dedup_window"])
                 .dropDuplicatesWithinWatermark(["cdr_id"]))
    q_cdr_silver = (cdr_clean.writeStream.foreachBatch(merge_into(cfg["tables"]["silver_cdr"], ["cdr_id"]))
                    .option("checkpointLocation", f"{ckpt}/silver_cdr")
                    .trigger(processingTime=cfg["streaming"]["trigger_silver"]).queryName("silver_cdr").start())

    # ---------- Gold: 5-minute payment KPIs (append once the watermark closes the window) ----------
    kpis = (spark.readStream.format("delta").option("skipChangeCommits", "true").load(cfg["tables"]["silver_payments"])
            .withWatermark("event_ts", cfg["streaming"]["watermark_payments"])
            .groupBy(F.window("event_ts", "5 minutes").alias("w"), "category", "channel")
            .agg(F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"),
                 F.avg("amount").alias("avg_amount"), F.approx_count_distinct("customer_id").alias("unique_customers"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "category", "channel", "txn_count", "total_amount", "avg_amount", "unique_customers"))
    q_gold = (kpis.writeStream.format("delta").outputMode("append")
              .option("checkpointLocation", f"{ckpt}/gold_kpis_5m")
              .trigger(processingTime="1 minute").queryName("gold_kpis_5m")
              .start(cfg["tables"]["gold_kpis_5m"]))

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
