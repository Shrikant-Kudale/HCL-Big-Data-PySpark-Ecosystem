"""
Day-10: CDC upserts/deletes with MERGE, schema evolution, time travel and restore on a Delta table.
Submit with: --packages io.delta:delta-spark_2.13:4.0.0
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

PATH = "hdfs:///lakehouse/bank/silver/accounts"


def main(changes_path):
    spark = (SparkSession.builder.appName("day10-delta-merge-cdc")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())

    changes = (spark.read.option("header", True).option("inferSchema", True).csv(changes_path)
               .withColumn("change_ts", F.to_timestamp("change_ts")))

    # Keep only the latest change per key in the batch (CDC feeds may contain several events per account)
    latest = (changes.withColumn("rn", F.row_number().over(
                  Window.partitionBy("account_id").orderBy(F.desc("change_ts"), F.desc("seq"))))
                     .filter("rn = 1").drop("rn"))

    if not DeltaTable.isDeltaTable(spark, PATH):
        (latest.filter("op != 'D'").drop("op", "seq", "change_ts")
               .write.format("delta").save(PATH))
    else:
        target = DeltaTable.forPath(spark, PATH)
        (target.alias("t")
            .merge(latest.alias("s"), "t.account_id = s.account_id")
            .whenMatchedDelete(condition="s.op = 'D'")
            .whenMatchedUpdate(condition="s.op = 'U'", set={
                "customer_id": "s.customer_id", "balance": "s.balance",
                "status": "s.status", "branch": "s.branch"})
            .whenNotMatchedInsert(condition="s.op = 'I' OR s.op = 'U'", values={
                "account_id": "s.account_id", "customer_id": "s.customer_id", "balance": "s.balance",
                "status": "s.status", "branch": "s.branch"})
            .execute())

    # Operation history = audit trail
    DeltaTable.forPath(spark, PATH).history(5).select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)

    # Schema evolution: a new nullable column arrives from the source
    evolved = spark.createDataFrame([(9001, 7001, 125000.0, "ACTIVE", "PUNE", "SALARY")],
                                    "account_id long, customer_id long, balance double, status string, branch string, product string")
    evolved.write.format("delta").mode("append").option("mergeSchema", "true").save(PATH)

    # Time travel and restore
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(PATH)
    print("rows at version 0:", v0.count(), "| rows now:", spark.read.format("delta").load(PATH).count())
    spark.sql(f"RESTORE TABLE delta.`{PATH}` TO VERSION AS OF 0")     # rollback after a bad load
    spark.stop()


if __name__ == "__main__":
    import sys
    main(sys.argv[1] if len(sys.argv) > 1 else "hdfs:///data/bank/cdc/accounts/dt=2026-11-25")
