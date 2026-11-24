"""
Day-09: Kafka -> Structured Streaming with event-time watermark, tumbling and sliding windows.
Submit with: --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("customer_id", LongType(), True),
    StructField("merchant", StringType(), True),
    StructField("category", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("event_ts", TimestampType(), True),
])

BOOTSTRAP = "broker1.hcl-bigdata.local:9092,broker2.hcl-bigdata.local:9092,broker3.hcl-bigdata.local:9092"
CHECKPOINT_BASE = "hdfs:///checkpoints/day09"


def main():
    spark = (SparkSession.builder.appName("day09-structured-streaming-windows")
             .config("spark.sql.shuffle.partitions", "48")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .getOrCreate())

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", "bank.card.transactions")
           .option("startingOffsets", "latest")
           .option("maxOffsetsPerTrigger", 500000)
           .option("failOnDataLoss", "true")
           .option("kafka.group.id", "risk-stream-cg")
           .load())

    events = (raw.select(F.col("key").cast("string").alias("kafka_key"),
                         F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
                         F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"))
                 .select("kafka_key", "partition", "offset", "kafka_ts", "e.*")
                 .filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull()))

    watermarked = events.withWatermark("event_ts", "10 minutes")

    # Tumbling 5-minute windows by category
    tumbling = (watermarked
                .groupBy(F.window("event_ts", "5 minutes").alias("w"), "category")
                .agg(F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"),
                     F.approx_count_distinct("customer_id").alias("unique_customers"))
                .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                        "category", "txn_count", "total_amount", "unique_customers"))

    # Sliding 15-minute window advancing every 5 minutes by channel
    sliding = (watermarked
               .groupBy(F.window("event_ts", "15 minutes", "5 minutes").alias("w"), "channel")
               .agg(F.sum("amount").alias("total_amount"), F.max("amount").alias("max_amount"))
               .select(F.col("w.start").alias("window_start"), "channel", "total_amount", "max_amount"))

    q1 = (tumbling.writeStream.outputMode("append")                  # emitted once the watermark closes the window
          .format("parquet")
          .option("path", "hdfs:///data/bank/streaming/tumbling_5m")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/tumbling_5m")
          .trigger(processingTime="30 seconds")
          .queryName("tumbling_5m").start())

    q2 = (sliding.writeStream.outputMode("update")
          .format("console").option("truncate", "false")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/sliding_15m")
          .trigger(processingTime="30 seconds")
          .queryName("sliding_15m").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
