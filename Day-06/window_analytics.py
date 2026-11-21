"""
Day-06: Window analytics via the DataFrame API (equivalent to the SQL file).
"""
import sys

from pyspark.sql import SparkSession, Window, functions as F


def main(path):
    spark = SparkSession.builder.appName("day06-window-analytics").getOrCreate()
    txns = (spark.read.option("header", True).option("inferSchema", True).csv(path)
            .withColumn("txn_ts", F.to_timestamp("txn_ts"))
            .withColumn("txn_date", F.to_date("txn_ts")))

    daily = txns.groupBy("customer_id", "txn_date").agg(F.sum("amount").alias("daily_spend"))

    by_customer_date = Window.partitionBy("customer_id").orderBy("txn_date")
    rolling_7 = by_customer_date.rowsBetween(-6, Window.currentRow)
    rolling_days = (Window.partitionBy("customer_id")
                    .orderBy(F.col("txn_date").cast("timestamp").cast("long"))
                    .rangeBetween(-7 * 86400, Window.currentRow))

    features = (daily
        .withColumn("prev_day_spend", F.lag("daily_spend", 1).over(by_customer_date))
        .withColumn("dod_change", F.col("daily_spend") - F.coalesce(F.col("prev_day_spend"), F.lit(0.0)))
        .withColumn("rolling_7_rows_avg", F.round(F.avg("daily_spend").over(rolling_7), 2))
        .withColumn("rolling_7_day_sum", F.round(F.sum("daily_spend").over(rolling_days), 2)))
    features.orderBy("customer_id", "txn_date").show(30, truncate=False)

    merchant_rank = Window.partitionBy("customer_id").orderBy(F.desc("merchant_spend"))
    top_merchants = (txns.groupBy("customer_id", "merchant").agg(F.sum("amount").alias("merchant_spend"))
        .withColumn("rank", F.rank().over(merchant_rank))
        .withColumn("dense_rank", F.dense_rank().over(merchant_rank))
        .withColumn("row_number", F.row_number().over(merchant_rank))
        .filter(F.col("dense_rank") <= 3))
    top_merchants.show(30, truncate=False)

    # Velocity: count of txns in preceding 10 minutes (RANGE frame on epoch seconds)
    velocity_w = (Window.partitionBy("customer_id").orderBy(F.col("txn_ts").cast("long"))
                  .rangeBetween(-600, Window.currentRow))
    txns.withColumn("txn_count_10m", F.count("*").over(velocity_w)).select(
        "txn_id", "customer_id", "txn_ts", "amount", "txn_count_10m").show(20, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/bank/curated/transactions_csv")
