"""Shared configuration loader and SparkSession factory for the capstone jobs."""
import re

import yaml
from pyspark.sql import SparkSession


def load_config(path="pipeline_config.yml"):
    with open(path, "r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    def resolve(value, root):
        if isinstance(value, str):
            def repl(match):
                node = root
                for part in match.group(1).split("."):
                    node = node[part]
                return str(node)
            return re.sub(r"\$\{([^}]+)\}", repl, value)
        if isinstance(value, dict):
            return {k: resolve(v, root) for k, v in value.items()}
        return value

    return resolve(raw, raw)


def build_spark(app_name, streaming=False):
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.adaptive.enabled", "true")
               .config("spark.sql.adaptive.skewJoin.enabled", "true")
               .config("spark.databricks.delta.optimizeWrite.enabled", "true")
               .config("spark.databricks.delta.schema.autoMerge.enabled", "true"))
    if streaming:
        builder = (builder
                   .config("spark.sql.streaming.stateStore.providerClass",
                           "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
                   .config("spark.sql.streaming.metricsEnabled", "true")
                   .config("spark.sql.shuffle.partitions", "96"))
    return builder.getOrCreate()
