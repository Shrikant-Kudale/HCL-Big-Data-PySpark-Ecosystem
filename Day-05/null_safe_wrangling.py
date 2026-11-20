"""
Day-05: Null-safe data wrangling for customer master data under ANSI mode.
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("day05-null-safe-wrangling")
         .config("spark.sql.ansi.enabled", "true").getOrCreate())

customers = spark.createDataFrame([
    (1, "  Asha  ", "MH", "1200.50", None),
    (2, "Ravi", None, "abc", "premium"),
    (3, None, "KA", None, "MASS"),
    (4, "Meera", "", "980", "mid"),
], "customer_id int, name string, circle string, monthly_spend string, segment string")

clean = (customers
    .withColumn("name", F.initcap(F.trim(F.coalesce("name", F.lit("UNKNOWN")))))
    .withColumn("circle", F.coalesce(F.nullif(F.trim("circle"), F.lit("")), F.lit("NA")))     # '' and NULL -> 'NA'
    .withColumn("monthly_spend", F.expr("try_cast(monthly_spend AS double)"))                  # invalid -> NULL, no failure
    .withColumn("spend_band", F.when(F.col("monthly_spend").isNull(), "UNKNOWN")
                               .when(F.col("monthly_spend") >= 1000, "HIGH")
                               .otherwise("LOW"))
    .withColumn("segment", F.upper(F.coalesce("segment", F.lit("UNSEGMENTED"))))
)
clean.show(truncate=False)

# Null-safe equality: NULL <=> NULL is true, NULL = NULL is NULL (row filtered out)
left = spark.createDataFrame([(1, "A"), (2, None)], "id int, code string")
right = spark.createDataFrame([(10, "A"), (20, None)], "rid int, code string")
left.join(right, left.code.eqNullSafe(right.code)).show()

# Null audit across all columns in one pass
audit = clean.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in clean.columns])
audit.show()

# Fill and drop policies
print(clean.na.fill({"monthly_spend": 0.0}).na.drop(subset=["customer_id"]).count())
spark.stop()
