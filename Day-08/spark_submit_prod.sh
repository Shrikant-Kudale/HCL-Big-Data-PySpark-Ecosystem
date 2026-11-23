#!/usr/bin/env bash
# Day-08: Production spark-submit template for YARN (HCLTech standard)
set -euo pipefail

APP_NAME="${APP_NAME:-telecom-revenue-assurance}"
APP_FILE="${APP_FILE:-partition_tuning.py}"
QUEUE="${QUEUE:-etl}"
RUN_DATE="${1:-$(date +%F)}"
EVENT_LOG_DIR="hdfs:///spark-history"
PY_ENV_ARCHIVE="${PY_ENV_ARCHIVE:-hdfs:///envs/pyspark_env.tar.gz#environment}"

spark-submit \
  --name "${APP_NAME}-${RUN_DATE}" \
  --master yarn \
  --deploy-mode cluster \
  --queue "${QUEUE}" \
  --archives "${PY_ENV_ARCHIVE}" \
  --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=./environment/bin/python \
  --conf spark.pyspark.python=./environment/bin/python \
  --driver-memory 8g \
  --driver-cores 2 \
  --executor-memory 17g \
  --executor-cores 5 \
  --conf spark.executor.memoryOverhead=3g \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=10 \
  --conf spark.dynamicAllocation.initialExecutors=20 \
  --conf spark.dynamicAllocation.maxExecutors=120 \
  --conf spark.dynamicAllocation.executorIdleTimeout=120s \
  --conf spark.memory.fraction=0.6 \
  --conf spark.memory.storageFraction=0.4 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.shuffle.partitions=2000 \
  --conf spark.sql.files.maxPartitionBytes=256m \
  --conf spark.sql.parquet.compression.codec=zstd \
  --conf spark.sql.execution.arrow.pyspark.enabled=true \
  --conf spark.speculation=true \
  --conf spark.network.timeout=600s \
  --conf spark.executor.heartbeatInterval=30s \
  --conf spark.task.maxFailures=6 \
  --conf spark.yarn.maxAppAttempts=2 \
  --conf spark.yarn.am.attemptFailuresValidityInterval=1h \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir="${EVENT_LOG_DIR}" \
  --conf "spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:+PrintFlagsFinal -Dlog4j.configurationFile=log4j2.properties" \
  --conf "spark.driver.extraJavaOptions=-XX:+UseG1GC" \
  --files log4j2.properties \
  "${APP_FILE}" \
  "hdfs:///data/telecom/curated/cdr_parquet/dt=${RUN_DATE}" \
  "hdfs:///data/telecom/marts/cdr_by_circle/dt=${RUN_DATE}"

echo "Submitted ${APP_NAME} for ${RUN_DATE}"
