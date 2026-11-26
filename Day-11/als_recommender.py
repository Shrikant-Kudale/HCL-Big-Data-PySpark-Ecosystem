"""
Day-11: Implicit-feedback ALS recommender for data add-on packs + ranking evaluation.
Input CSV columns: user_id, item_id, interactions
"""
import sys

from pyspark.ml.evaluation import RankingEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, functions as F


def main(path, out_path):
    spark = SparkSession.builder.appName("day11-als-recommender").getOrCreate()
    ratings = (spark.read.option("header", True).option("inferSchema", True).csv(path)
               .select(F.col("user_id").cast("int"), F.col("item_id").cast("int"),
                       F.col("interactions").cast("float").alias("rating")))

    train, test = ratings.randomSplit([0.8, 0.2], seed=21)
    train = train.cache()

    als = ALS(userCol="user_id", itemCol="item_id", ratingCol="rating",
              implicitPrefs=True, alpha=20.0, rank=32, regParam=0.05, maxIter=15,
              numUserBlocks=32, numItemBlocks=32, coldStartStrategy="drop", nonnegative=True, seed=5)
    model = als.fit(train)

    # Ranking evaluation: compare top-10 recommendations with held-out interactions
    recs = model.recommendForAllUsers(10).select("user_id", F.col("recommendations.item_id").alias("prediction"))
    truth = (test.groupBy("user_id").agg(F.collect_list("item_id").alias("label")))
    scored = recs.join(truth, "user_id").select(F.col("prediction").cast("array<double>"),
                                                F.col("label").cast("array<double>"))
    for metric in ["precisionAtK", "ndcgAtK", "recallAtK"]:
        value = RankingEvaluator(metricName=metric, k=10).evaluate(scored)
        print(f"{metric}@10 = {value:.4f}")

    # Serving outputs
    model.recommendForAllUsers(5).select("user_id", F.explode("recommendations").alias("rec")) \
         .select("user_id", F.col("rec.item_id").alias("item_id"), F.round("rec.rating", 4).alias("score")) \
         .write.mode("overwrite").parquet(out_path)

    # Popularity fallback for cold-start users
    popular = ratings.groupBy("item_id").agg(F.sum("rating").alias("popularity")).orderBy(F.desc("popularity")).limit(5)
    popular.show()
    train.unpersist()
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/telecom/features/addon_interactions",
         sys.argv[2] if len(sys.argv) > 2 else "hdfs:///data/telecom/marts/addon_recommendations")
