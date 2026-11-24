"""
Day-09: Stateful deduplication bounded by a watermark, with idempotent Delta upsert via foreachBatch.
Submit with: --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0,io.delta:delta-spark_2.13:4.0.0
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

SCHEMA = StructType([
    StructField("event_id", StringType(), False), StructField("customer_id", LongType(), True),
    StructField("merchant", StringType(), True), StructField("category", StringType(), True),
    StructField("channel", StringType(), True), StructField("amount", DoubleType(), True),
    StructField("event_ts", TimestampType(), True),
])
TARGET = "hdfs:///lakehouse/bank/silver/card_transactions"


def upsert_batch(batch_df, batch_id):
    """Idempotent: re-running the same micro-batch after a failure cannot create duplicates."""
    spark = batch_df.sparkSession
    if not DeltaTable.isDeltaTable(spark, TARGET):
        batch_df.limit(0).write.format("delta").mode("overwrite").save(TARGET)
    (DeltaTable.forPath(spark, TARGET).alias("t")
        .merge(batch_df.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll().execute())


def main():
    spark = (SparkSession.builder.appName("day09-streaming-dedup")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .getOrCreate())

    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "broker1.hcl-bigdata.local:9092")
              .option("subscribe", "bank.card.transactions")
              .option("startingOffsets", "earliest").load()
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
              .filter(F.col("event_id").isNotNull()))

    # State for seen event_ids is dropped once they fall behind the watermark
    deduped = (events.withWatermark("event_ts", "30 minutes")
                     .dropDuplicatesWithinWatermark(["event_id"]))

    query = (deduped.writeStream
             .foreachBatch(upsert_batch)
             .option("checkpointLocation", "hdfs:///checkpoints/day09/dedup")
             .trigger(processingTime="20 seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
