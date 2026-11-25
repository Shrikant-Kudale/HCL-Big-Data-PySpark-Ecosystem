"""
Day-10: Apache Iceberg hidden partitioning, partition evolution, snapshots and maintenance procedures.
Submit with: --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0
"""
from pyspark.sql import SparkSession, functions as F


def main():
    spark = (SparkSession.builder.appName("day10-iceberg")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "hadoop")
             .config("spark.sql.catalog.lake.warehouse", "hdfs:///lakehouse/iceberg")
             .getOrCreate())

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.telecom")

    # Hidden partitioning: partition values are derived from columns via transforms
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.telecom.cdr_events (
            cdr_id STRING, msisdn STRING, call_type STRING, event_ts TIMESTAMP,
            bytes_used BIGINT, charge_inr DECIMAL(10,2), circle STRING)
        USING iceberg
        PARTITIONED BY (days(event_ts), bucket(16, msisdn))
        TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet',
                       'write.parquet.compression-codec'='zstd',
                       'write.target-file-size-bytes'='536870912',
                       'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read',
                       'write.merge.mode'='merge-on-read')
    """)

    sample = (spark.range(0, 1_000_000)
              .select(F.col("id").cast("string").alias("cdr_id"),
                      F.format_string("9198%08d", (F.col("id") % 500000).cast("int")).alias("msisdn"),
                      F.when(F.col("id") % 3 == 0, "DATA").when(F.col("id") % 3 == 1, "VOICE").otherwise("SMS").alias("call_type"),
                      (F.lit("2026-11-25 00:00:00").cast("timestamp") + F.expr("make_interval(0,0,0,0,0,0,cast(id % 86400 as double))")).alias("event_ts"),
                      (F.rand(3) * 1_000_000).cast("long").alias("bytes_used"),
                      F.round(F.rand(4) * 50, 2).cast("decimal(10,2)").alias("charge_inr"),
                      F.when(F.col("id") % 2 == 0, "MH").otherwise("KA").alias("circle")))
    sample.writeTo("lake.telecom.cdr_events").append()

    # Query by the raw timestamp - Iceberg prunes day partitions automatically (no dt column required)
    spark.sql("""
        SELECT circle, SUM(charge_inr) revenue FROM lake.telecom.cdr_events
        WHERE event_ts >= TIMESTAMP '2026-11-25 10:00:00' AND event_ts < TIMESTAMP '2026-11-25 12:00:00'
        GROUP BY circle
    """).explain(mode="formatted")

    # Partition evolution: switch to hourly granularity for new data; old files keep their layout
    spark.sql("ALTER TABLE lake.telecom.cdr_events REPLACE PARTITION FIELD days(event_ts) WITH hours(event_ts)")

    # Row-level operations (merge-on-read writes delete files instead of rewriting data files)
    spark.sql("DELETE FROM lake.telecom.cdr_events WHERE charge_inr < 0.5")
    spark.sql("UPDATE lake.telecom.cdr_events SET call_type = 'DATA' WHERE call_type = 'GPRS'")

    # Metadata tables and time travel
    spark.sql("SELECT snapshot_id, committed_at, operation FROM lake.telecom.cdr_events.snapshots").show(truncate=False)
    spark.sql("SELECT partition, record_count, file_count FROM lake.telecom.cdr_events.partitions").show(truncate=False)
    first_snapshot = spark.sql("SELECT snapshot_id FROM lake.telecom.cdr_events.snapshots ORDER BY committed_at LIMIT 1").first()[0]
    spark.sql(f"SELECT COUNT(*) FROM lake.telecom.cdr_events VERSION AS OF {first_snapshot}").show()

    # Table maintenance procedures
    spark.sql("CALL lake.system.rewrite_data_files(table => 'telecom.cdr_events', strategy => 'sort', "
              "sort_order => 'msisdn ASC NULLS LAST', options => map('target-file-size-bytes','536870912'))")
    spark.sql("CALL lake.system.rewrite_position_delete_files(table => 'telecom.cdr_events')")
    spark.sql("CALL lake.system.expire_snapshots(table => 'telecom.cdr_events', older_than => TIMESTAMP '2026-11-18 00:00:00', retain_last => 5)")
    spark.sql("CALL lake.system.remove_orphan_files(table => 'telecom.cdr_events')")
    spark.stop()


if __name__ == "__main__":
    main()
