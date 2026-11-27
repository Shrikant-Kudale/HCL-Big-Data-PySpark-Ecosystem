"""
Day-12: Real-time fraud scoring. Silver payments stream -> features -> MLlib PipelineModel -> alerts (Delta + Kafka).
Streaming cannot use window-function features directly, so velocity is computed with a bounded stateful aggregation
in foreachBatch against recent history read from the Silver table.
"""
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window, functions as F

from common_config import build_spark, load_config


def score_batch_factory(cfg, model):
    silver = cfg["tables"]["silver_payments"]
    threshold = cfg["fraud"]["alert_threshold"]
    high_value = cfg["fraud"]["high_value_rule_inr"]
    velocity_limit = cfg["fraud"]["velocity_rule_count_10m"]
    alerts_path = cfg["tables"]["gold_fraud_alerts"]
    alerts_topic = cfg["kafka"]["topics"]["fraud_alerts"]
    bootstrap = cfg["kafka"]["bootstrap_servers"]

    def score(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        spark = batch_df.sparkSession
        min_ts = batch_df.agg(F.min("event_ts")).first()[0]
        history = (spark.read.format("delta").load(silver)
                   .filter(F.col("event_ts") >= F.lit(min_ts) - F.expr("INTERVAL 1 HOUR"))
                   .select("event_id", "customer_id", "merchant", "device_id", "country", "category", "channel", "amount", "event_ts"))
        combined = (history.unionByName(batch_df.select(*history.columns)).dropDuplicates(["event_id"]))

        w10 = Window.partitionBy("customer_id").orderBy(F.col("event_ts").cast("long")).rangeBetween(-600, 0)
        w1h = Window.partitionBy("customer_id").orderBy(F.col("event_ts").cast("long")).rangeBetween(-3600, 0)
        wc = Window.partitionBy("customer_id")
        first_seen = Window.partitionBy("customer_id", "device_id").orderBy("event_ts")
        feats = (combined.withColumn("amount", F.col("amount").cast("double"))
                 .withColumn("txn_count_10m", F.count("*").over(w10).cast("double"))
                 .withColumn("amount_sum_1h", F.sum("amount").over(w1h))
                 .withColumn("amount_vs_cust_avg", F.col("amount") / F.greatest(F.avg("amount").over(wc), F.lit(1.0)))
                 .withColumn("hour_of_day", F.hour("event_ts").cast("double"))
                 .withColumn("is_new_device", (F.row_number().over(first_seen) == 1).cast("double")))

        current = feats.join(batch_df.select("event_id"), "event_id", "inner")      # score only this micro-batch
        scored = (model.transform(current)
                  .withColumn("fraud_score", vector_to_array("probability").getItem(1))
                  .withColumn("rule_high_value", F.col("amount") >= high_value)
                  .withColumn("rule_velocity", F.col("txn_count_10m") >= velocity_limit))
        alerts = (scored.filter((F.col("fraud_score") >= threshold) | F.col("rule_high_value") | F.col("rule_velocity"))
                  .select("event_id", "customer_id", "merchant",
                          "amount", "country", "device_id", "event_ts", "fraud_score", "rule_high_value", "rule_velocity",
                          F.current_timestamp().alias("scored_at"), F.lit(batch_id).alias("batch_id")))

        alerts.write.format("delta").mode("append").save(alerts_path)
        (alerts.select(F.col("event_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
               .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", alerts_topic).save())
    return score


def main():
    cfg = load_config()
    spark = build_spark("day12-fraud-scoring", streaming=True)
    model = PipelineModel.load(cfg["fraud"]["model_path"])

    stream = spark.readStream.format("delta").option("maxFilesPerTrigger", 50).option("skipChangeCommits", "true").load(cfg["tables"]["silver_payments"])
    query = (stream.writeStream.foreachBatch(score_batch_factory(cfg, model))
             .option("checkpointLocation", f"{cfg['platform']['checkpoint_root']}/fraud_scoring")
             .trigger(processingTime="10 seconds").queryName("fraud_scoring").start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
