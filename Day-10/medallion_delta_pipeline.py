"""
Day-10: Bronze -> Silver -> Gold Medallion pipeline on Delta Lake (batch/incremental).
Submit with: --packages io.delta:delta-spark_2.13:4.0.0
"""
import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType

BASE = "hdfs:///lakehouse/telecom"
BRONZE, SILVER, GOLD = f"{BASE}/bronze/cdr", f"{BASE}/silver/cdr", f"{BASE}/gold/daily_revenue_by_circle"


def build_spark():
    return (SparkSession.builder.appName("day10-medallion-delta")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
            .config("spark.databricks.delta.optimizeWrite.enabled", "true")
            .config("spark.databricks.delta.autoCompact.enabled", "true")
            .getOrCreate())


def to_bronze(spark, source_path, run_date):
    """Append raw data untouched + lineage columns. Immutable, replayable."""
    raw = (spark.read.option("header", True).csv(source_path)       # everything as string on purpose
           .withColumn("_ingest_ts", F.current_timestamp())
           .withColumn("_source_file", F.input_file_name())
           .withColumn("_ingest_date", F.lit(run_date).cast("date")))
    (raw.write.format("delta").mode("append").partitionBy("_ingest_date").save(BRONZE))


def to_silver(spark, run_date):
    bronze = spark.read.format("delta").load(BRONZE).filter(F.col("_ingest_date") == F.lit(run_date).cast("date"))

    typed = (bronze
             .withColumn("start_ts", F.try_to_timestamp("start_ts"))
             .withColumn("duration_sec", F.col("duration_sec").try_cast("int"))
             .withColumn("bytes_used", F.col("bytes_used").try_cast("bigint"))
             .withColumn("charge_inr", F.col("charge_inr").try_cast(DecimalType(10, 2)))
             .withColumn("call_type", F.upper(F.trim("call_type"))))

    valid_cond = (F.col("cdr_id").isNotNull() & F.col("msisdn").rlike("^[0-9]{12}$") &
                  F.col("start_ts").isNotNull() & (F.col("charge_inr") >= 0) &
                  F.col("call_type").isin("VOICE", "DATA", "SMS"))

    quarantine = typed.filter(~valid_cond).withColumn("_dq_reason", F.lit("failed_validation"))
    quarantine.write.format("delta").mode("append").save(f"{BASE}/silver/cdr_quarantine")

    clean = (typed.filter(valid_cond)
             .withColumn("start_date", F.to_date("start_ts"))
             .dropDuplicates(["cdr_id"])
             .select("cdr_id", "msisdn", "call_type", "start_ts", "start_date", "duration_sec",
                     "bytes_used", "cell_id", "circle", "charge_inr", "_ingest_ts"))

    if not DeltaTable.isDeltaTable(spark, SILVER):
        clean.write.format("delta").partitionBy("start_date").save(SILVER)
    else:
        (DeltaTable.forPath(spark, SILVER).alias("t")
            .merge(clean.alias("s"), "t.cdr_id = s.cdr_id AND t.start_date = s.start_date")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll().execute())


def to_gold(spark, run_date):
    silver = spark.read.format("delta").load(SILVER).filter(F.col("start_date") == F.lit(run_date).cast("date"))
    daily = (silver.groupBy("start_date", "circle")
             .agg(F.count("*").alias("record_count"),
                  F.sum(F.when(F.col("call_type") == "VOICE", F.col("duration_sec"))).alias("voice_seconds"),
                  F.sum(F.when(F.col("call_type") == "DATA", F.col("bytes_used"))).alias("data_bytes"),
                  F.sum("charge_inr").alias("revenue_inr")))
    (daily.write.format("delta").mode("overwrite")
          .option("replaceWhere", f"start_date = '{run_date}'")      # idempotent re-run for the same day
          .partitionBy("start_date").save(GOLD))


if __name__ == "__main__":
    run_date = sys.argv[1] if len(sys.argv) > 1 else "2026-11-25"
    src = sys.argv[2] if len(sys.argv) > 2 else f"hdfs:///data/telecom/raw/cdr/dt={run_date}"
    spark = build_spark()
    to_bronze(spark, src, run_date)
    to_silver(spark, run_date)
    to_gold(spark, run_date)
    spark.read.format("delta").load(GOLD).orderBy(F.desc("revenue_inr")).show(10, truncate=False)
    spark.stop()
