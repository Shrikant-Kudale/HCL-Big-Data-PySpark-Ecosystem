"""
Day-07: Broadcast, Sort-Merge and Shuffle-Hash joins with explicit hints and plan inspection.
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast


def main():
    spark = (SparkSession.builder.appName("day07-join-strategies")
             .config("spark.sql.adaptive.enabled", "false")      # disabled to observe the static plan strategies
             .config("spark.sql.autoBroadcastJoinThreshold", str(20 * 1024 * 1024))
             .getOrCreate())

    cdr = (spark.range(0, 20_000_000)
           .select((F.col("id") % 1_000_000).alias("subscriber_id"),
                   (F.col("id") % 50).alias("plan_id"),
                   F.round(F.rand(1) * 100, 2).alias("charge")))
    plans = spark.range(0, 50).select(F.col("id").alias("plan_id"), F.concat(F.lit("PLAN-"), F.col("id")).alias("plan_name"))
    subscribers = spark.range(0, 1_000_000).select(F.col("id").alias("subscriber_id"),
                                                    F.when(F.col("id") % 5 == 0, "PREMIUM").otherwise("MASS").alias("tier"))

    # 1) Broadcast Hash Join - tiny dimension, big fact: no shuffle on the fact side
    bhj = cdr.join(broadcast(plans), "plan_id")
    bhj.explain(mode="formatted")      # BroadcastHashJoin + BroadcastExchange

    # 2) Sort-Merge Join - two large sides (forced by disabling broadcast)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    smj = cdr.join(subscribers, "subscriber_id")
    smj.explain(mode="formatted")      # SortMergeJoin with Exchange hashpartitioning + Sort on both sides

    # 3) Shuffle Hash Join via hint
    shj = cdr.join(subscribers.hint("shuffle_hash"), "subscriber_id")
    shj.explain(mode="formatted")      # ShuffledHashJoin, build side = subscribers

    # 4) Explicit merge hint
    cdr.hint("merge").join(subscribers, "subscriber_id").explain()

    # 5) SQL hint syntax
    cdr.createOrReplaceTempView("cdr")
    plans.createOrReplaceTempView("plans")
    spark.sql("""
        SELECT /*+ BROADCAST(p) */ p.plan_name, SUM(c.charge) AS revenue
        FROM cdr c JOIN plans p ON c.plan_id = p.plan_id
        GROUP BY p.plan_name
    """).explain(mode="formatted")

    # 6) Join type semantics useful in data-quality checks
    orphan_cdr = cdr.join(subscribers, "subscriber_id", "left_anti")   # CDRs with no subscriber
    print("orphans:", orphan_cdr.count())
    spark.stop()


if __name__ == "__main__":
    main()
