"""
Day-12: Kafka -> Bronze Delta for CDR and payment streams (raw payload preserved, lineage columns added).
"""
from pyspark.sql import functions as F

from common_config import build_spark, load_config


def kafka_stream(spark, cfg, topic):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
            .option("subscribe", topic)
            .option("startingOffsets", cfg["kafka"]["starting_offsets"])
            .option("maxOffsetsPerTrigger", cfg["kafka"]["max_offsets_per_trigger"])
            .option("failOnDataLoss", "true")
            .load()
            .select(F.col("key").cast("string").alias("kafka_key"),
                    F.col("value").cast("string").alias("raw_payload"),
                    F.col("topic"), F.col("partition"), F.col("offset"),
                    F.col("timestamp").alias("kafka_ts"),
                    F.current_timestamp().alias("ingest_ts"),
                    F.to_date(F.col("timestamp")).alias("ingest_date")))


def main():
    cfg = load_config()
    spark = build_spark("day12-kafka-to-bronze", streaming=True)

    queries = []
    for topic_key, table_key in (("cdr", "bronze_cdr"), ("payments", "bronze_payments")):
        stream = kafka_stream(spark, cfg, cfg["kafka"]["topics"][topic_key])
        q = (stream.writeStream.format("delta").outputMode("append")
             .partitionBy("ingest_date")
             .option("checkpointLocation", f"{cfg['platform']['checkpoint_root']}/bronze_{topic_key}")
             .option("mergeSchema", "true")
             .trigger(processingTime=cfg["streaming"]["trigger_bronze"])
             .queryName(f"bronze_{topic_key}")
             .start(cfg["tables"][table_key]))
        queries.append(q)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
