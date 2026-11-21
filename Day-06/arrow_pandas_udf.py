"""
Day-06: Arrow-optimized Python UDFs and vectorized Pandas UDFs (Spark 4.x).
Requires: pyarrow, pandas, numpy on every executor.
"""
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import pandas_udf, udf
from pyspark.sql.types import DoubleType, StringType


# 1) Classic (pickle) Python UDF: slowest, kept for comparison
@udf(returnType=StringType())
def amount_band_slow(amount):
    if amount is None:
        return "UNKNOWN"
    return "HIGH" if amount >= 10000 else "MEDIUM" if amount >= 1000 else "LOW"


# 2) Arrow-optimized Python UDF: same row logic, columnar transport via Arrow
@udf(returnType=StringType(), useArrow=True)
def amount_band_arrow(amount):
    if amount is None:
        return "UNKNOWN"
    return "HIGH" if amount >= 10000 else "MEDIUM" if amount >= 1000 else "LOW"


# 3) Vectorized Pandas UDF: operate on whole batches using NumPy
@pandas_udf(DoubleType())
def robust_zscore(amount: pd.Series) -> pd.Series:
    values = amount.astype("float64")
    median = np.nanmedian(values)
    mad = np.nanmedian(np.abs(values - median))
    if mad == 0 or np.isnan(mad):
        return pd.Series(np.zeros(len(values)), index=values.index)
    return 0.6745 * (values - median) / mad


# 4) Series-to-scalar (grouped aggregate) Pandas UDF
@pandas_udf(DoubleType())
def p95(amount: pd.Series) -> float:
    return float(np.nanpercentile(amount.astype("float64"), 95))


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("day06-arrow-pandas-udf")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "20000")
             .config("spark.sql.execution.pythonUDF.arrow.enabled", "true")
             .getOrCreate())

    df = (spark.range(0, 2_000_000)
          .withColumn("customer_id", (F.col("id") % 5000).cast("long"))
          .withColumn("amount", F.round(F.abs(F.randn(42)) * 2500, 2)))

    scored = (df.withColumn("band_slow", amount_band_slow("amount"))
                .withColumn("band_arrow", amount_band_arrow("amount"))
                .withColumn("z", robust_zscore("amount")))
    scored.groupBy("band_arrow").count().show()

    (scored.groupBy("customer_id").agg(p95("amount").alias("p95_amount"), F.max("z").alias("max_z"))
           .orderBy(F.desc("max_z")).show(10))

    # Preferred: built-in expression, fully optimizable and codegen-friendly
    (df.withColumn("band_builtin", F.when(F.col("amount") >= 10000, "HIGH")
                                    .when(F.col("amount") >= 1000, "MEDIUM").otherwise("LOW"))
       .groupBy("band_builtin").count().show())
    spark.stop()
