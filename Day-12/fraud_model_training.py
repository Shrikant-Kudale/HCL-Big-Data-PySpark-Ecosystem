"""
Day-12: Train the fraud-scoring PipelineModel (GBT + CrossValidator) from labelled Silver payments.
"""
import sys
from datetime import timedelta

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import Window, functions as F

from common_config import build_spark, load_config

CATEGORICAL = ["category", "channel", "country"]
NUMERIC = ["amount", "txn_count_10m", "amount_sum_1h", "amount_vs_cust_avg", "hour_of_day", "is_new_device"]


def add_features(df):
    """Same feature logic is reused by the streaming scorer through the stored PipelineModel inputs."""
    w10 = Window.partitionBy("customer_id").orderBy(F.col("event_ts").cast("long")).rangeBetween(-600, 0)
    w1h = Window.partitionBy("customer_id").orderBy(F.col("event_ts").cast("long")).rangeBetween(-3600, 0)
    wc = Window.partitionBy("customer_id")
    first_seen = Window.partitionBy("customer_id", "device_id").orderBy("event_ts")
    return (df.withColumn("amount", F.col("amount").cast("double"))
              .withColumn("txn_count_10m", F.count("*").over(w10).cast("double"))
              .withColumn("amount_sum_1h", F.sum("amount").over(w1h))
              .withColumn("amount_vs_cust_avg", F.col("amount") / F.greatest(F.avg("amount").over(wc), F.lit(1.0)))
              .withColumn("hour_of_day", F.hour("event_ts").cast("double"))
              .withColumn("is_new_device", (F.row_number().over(first_seen) == 1).cast("double")))


def main(labelled_path, model_out):
    spark = build_spark("day12-fraud-training")

    df = add_features(spark.read.format("delta").load(labelled_path)).withColumn("label", F.col("is_fraud").cast("double"))
    fraud_ratio = df.filter("label = 1.0").count() / df.count()
    df = df.withColumn("w", F.when(F.col("label") == 1.0, 1.0 / max(fraud_ratio, 1e-6)).otherwise(1.0))

    # Time-based split prevents leakage: train on older data, validate on the most recent week
    cutoff = df.agg(F.max("event_ts")).first()[0] - timedelta(days=7)
    train, test = df.filter(F.col("event_ts") <= F.lit(cutoff)), df.filter(F.col("event_ts") > F.lit(cutoff))
    train = train.cache()

    stages = [Imputer(inputCols=NUMERIC, outputCols=[f"{c}_i" for c in NUMERIC], strategy="median")]
    stages += [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    stages += [OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL], outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep"),
               VectorAssembler(inputCols=[f"{c}_i" for c in NUMERIC] + [f"{c}_ohe" for c in CATEGORICAL],
                               outputCol="features", handleInvalid="keep")]
    gbt = GBTClassifier(labelCol="label", featuresCol="features", weightCol="w", seed=3)
    pipeline = Pipeline(stages=stages + [gbt])

    grid = (ParamGridBuilder().addGrid(gbt.maxDepth, [4, 6]).addGrid(gbt.maxIter, [40, 80])
            .addGrid(gbt.stepSize, [0.05, 0.1]).build())
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
    cv = CrossValidator(estimator=pipeline, estimatorParamMaps=grid, evaluator=evaluator, numFolds=3, parallelism=4, seed=9)
    model = cv.fit(train).bestModel

    print("Hold-out PR-AUC:", evaluator.evaluate(model.transform(test)))
    model.write().overwrite().save(model_out)
    train.unpersist()
    spark.stop()


if __name__ == "__main__":
    cfg_ = load_config()
    main(sys.argv[1] if len(sys.argv) > 1 else f"{cfg_['platform']['lakehouse_root']}/gold/fraud_training_set",
         sys.argv[2] if len(sys.argv) > 2 else cfg_["fraud"]["model_path"])
