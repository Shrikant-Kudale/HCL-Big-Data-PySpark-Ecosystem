"""
Day-11: Distributed churn prediction with an MLlib Pipeline, RandomForest/GBT and CrossValidator tuning.
"""
import sys

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession, functions as F

CATEGORICAL = ["circle", "plan_type", "payment_mode"]
NUMERIC = ["tenure_months", "monthly_charges", "avg_data_gb", "avg_voice_min", "support_calls_90d",
           "late_payments_6m", "roaming_spend"]


def build_stages(classifier):
    imputer = Imputer(inputCols=NUMERIC, outputCols=[f"{c}_imp" for c in NUMERIC], strategy="median")
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                            outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep")
    assembler = VectorAssembler(inputCols=[f"{c}_imp" for c in NUMERIC] + [f"{c}_ohe" for c in CATEGORICAL],
                                outputCol="features_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True)
    return [imputer, *indexers, encoder, assembler, scaler, classifier]


def evaluate(model, df, label):
    scored = model.transform(df)
    pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(scored)
    roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(scored)
    f1 = MulticlassClassificationEvaluator(labelCol="label", metricName="f1").evaluate(scored)
    print(f"[{label}] PR-AUC={pr:.4f} ROC-AUC={roc:.4f} F1={f1:.4f}")
    return pr


def main(path, model_out):
    spark = (SparkSession.builder.appName("day11-mllib-churn")
             .config("spark.sql.shuffle.partitions", "200").getOrCreate())

    df = (spark.read.option("header", True).option("inferSchema", True).csv(path)
          .withColumn("label", F.col("churned").cast("double")).drop("churned"))

    # Class weights counter the imbalance without discarding data
    pos_ratio = df.filter("label = 1.0").count() / df.count()
    df = df.withColumn("class_weight", F.when(F.col("label") == 1.0, 1.0 / max(pos_ratio, 1e-6)).otherwise(1.0 / (1 - pos_ratio)))

    train, test = df.randomSplit([0.8, 0.2], seed=42)
    train = train.repartition(64).cache()
    print("train rows:", train.count())

    rf = RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="class_weight", seed=7)
    gbt = GBTClassifier(labelCol="label", featuresCol="features", weightCol="class_weight", seed=7)
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")

    results = {}
    for name, clf, grid in [
        ("random_forest", rf, ParamGridBuilder().addGrid(rf.numTrees, [50, 100])
                                                .addGrid(rf.maxDepth, [6, 10])
                                                .addGrid(rf.maxBins, [32, 64]).build()),
        ("gbt", gbt, ParamGridBuilder().addGrid(gbt.maxIter, [30, 60])
                                       .addGrid(gbt.maxDepth, [4, 6])
                                       .addGrid(gbt.stepSize, [0.05, 0.1]).build()),
    ]:
        cv = CrossValidator(estimator=Pipeline(stages=build_stages(clf)), estimatorParamMaps=grid,
                            evaluator=evaluator, numFolds=3, parallelism=4, seed=11)
        cv_model = cv.fit(train)
        best = cv_model.bestModel
        results[name] = (evaluate(best, test, name), best)
        print(name, "avg CV PR-AUC per param map:", [round(m, 4) for m in cv_model.avgMetrics])

    winner_name, (winner_score, winner) = max(results.items(), key=lambda kv: kv[1][0])
    print(f"Champion model: {winner_name} (PR-AUC={winner_score:.4f})")

    # Feature importances mapped back to names
    final_stage = winner.stages[-1]
    names = [f"{c}_imp" for c in NUMERIC] + [f"{c}_ohe" for c in CATEGORICAL]
    for n, imp in sorted(zip(names, final_stage.featureImportances.toArray()[:len(names)]), key=lambda x: -x[1])[:10]:
        print(f"{n}: {imp:.4f}")

    winner.write().overwrite().save(model_out)              # whole PipelineModel: preprocessing + classifier
    train.unpersist()
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/telecom/features/churn_training",
         sys.argv[2] if len(sys.argv) > 2 else "hdfs:///models/telecom/churn/v2026_11_26")
