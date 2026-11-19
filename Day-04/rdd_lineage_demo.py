"""
Day-04: Lazy evaluation, lineage, partitions, stage boundaries and mapPartitions patterns.
"""
from pyspark.sql import SparkSession


class RegionLookup:
    """Stand-in for an expensive per-partition resource (DB connection, ML model, geo index)."""
    TABLE = {"MH": "West", "KA": "South", "DL": "North", "TN": "South"}

    def get(self, circle):
        return self.TABLE.get(circle, "Unknown")


def enrich_partition(rows):
    lookup = RegionLookup()          # built once per partition, not once per record
    for circle, msisdn, bytes_used in rows:
        yield (lookup.get(circle), msisdn, bytes_used)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("day04-rdd-lineage").getOrCreate()
    sc = spark.sparkContext

    data = [("MH", f"98000000{i:02d}", i * 1000) for i in range(40)] + \
           [("KA", f"98010000{i:02d}", i * 500) for i in range(40)]
    rdd = sc.parallelize(data, numSlices=8)
    print("initial partitions:", rdd.getNumPartitions())

    # Nothing executes until an action is called (lazy)
    enriched = rdd.mapPartitions(enrich_partition)
    by_region = enriched.map(lambda r: (r[0], r[2])).reduceByKey(lambda a, b: a + b, numPartitions=4)
    print(by_region.toDebugString().decode())   # ShuffledRDD marks the stage boundary

    print("results:", by_region.collect())      # job triggered here: Stage 0 (8 tasks) -> Stage 1 (4 tasks)

    # Narrow dependency: coalesce merges partitions without a shuffle
    print("coalesced partitions:", rdd.coalesce(2).getNumPartitions())
    # Wide dependency: repartition triggers a full shuffle
    print("repartitioned partitions:", rdd.repartition(16).getNumPartitions())

    # Broadcast variable: ship read-only lookup once per executor instead of once per task
    thresholds = sc.broadcast({"MH": 10000, "KA": 5000})
    heavy = rdd.filter(lambda r: r[2] > thresholds.value.get(r[0], 0))
    print("heavy users:", heavy.count())

    # Debug partition contents
    print(rdd.glom().map(len).collect())
    spark.stop()
