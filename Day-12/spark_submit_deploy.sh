#!/usr/bin/env bash
# Day-12: Production deployment of the converged Telecom + Banking lakehouse streaming jobs.
# Usage: ./spark_submit_deploy.sh {bronze|silver_gold|scoring|customer360|train|status|stop} [run_date]
set -euo pipefail

ENVIRONMENT="${ENVIRONMENT:-prod}"
JOB="${1:-status}"
RUN_DATE="${2:-$(date +%F)}"
APP_DIR="$(cd "$(dirname "$0")" && pwd)"
PACKAGES="io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"
PY_ENV="hdfs:///envs/pyspark_env.tar.gz#environment"
COMMON=(
  --master yarn --deploy-mode cluster
  --packages "${PACKAGES}"
  --archives "${PY_ENV}"
  --py-files "${APP_DIR}/common_config.py"
  --files "${APP_DIR}/pipeline_config.yml"
  --conf spark.pyspark.python=./environment/bin/python
  --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=./environment/bin/python
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer
  --conf spark.sql.adaptive.enabled=true
  --conf spark.yarn.maxAppAttempts=4
  --conf spark.yarn.am.attemptFailuresValidityInterval=1h
  --conf spark.yarn.max.executor.failures=20
  --conf spark.task.maxFailures=8
  --conf spark.network.timeout=600s
  --conf spark.eventLog.enabled=true
  --conf spark.eventLog.dir=hdfs:///spark-history
  --conf "spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35"
)

submit() { echo "[$(date '+%F %T')] Submitting $1 (${ENVIRONMENT})"; spark-submit "${@:2}"; }

case "${JOB}" in
  bronze)
    submit kafka_to_bronze "${COMMON[@]}" --name day12-kafka-to-bronze --queue streaming \
      --driver-memory 4g --executor-memory 8g --executor-cores 4 --num-executors 12 \
      --conf spark.dynamicAllocation.enabled=false \
      --conf spark.streaming.stopGracefullyOnShutdown=true \
      "${APP_DIR}/kafka_to_bronze.py" ;;
  silver_gold)
    submit bronze_to_silver_gold "${COMMON[@]}" --name day12-bronze-to-silver-gold --queue streaming \
      --driver-memory 6g --executor-memory 14g --executor-cores 5 --num-executors 16 \
      --conf spark.executor.memoryOverhead=3g \
      --conf spark.dynamicAllocation.enabled=false \
      --conf spark.sql.shuffle.partitions=96 \
      --conf spark.streaming.stopGracefullyOnShutdown=true \
      "${APP_DIR}/bronze_to_silver_gold.py" ;;
  scoring)
    submit fraud_scoring_stream "${COMMON[@]}" --name day12-fraud-scoring --queue streaming \
      --driver-memory 6g --executor-memory 12g --executor-cores 4 --num-executors 10 \
      --conf spark.dynamicAllocation.enabled=false \
      --conf spark.streaming.stopGracefullyOnShutdown=true \
      "${APP_DIR}/fraud_scoring_stream.py" ;;
  customer360)
    submit customer360 "${COMMON[@]}" --name "day12-customer360-${RUN_DATE}" --queue etl \
      --driver-memory 6g --executor-memory 16g --executor-cores 5 \
      --conf spark.dynamicAllocation.enabled=true --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
      --conf spark.dynamicAllocation.maxExecutors=100 \
      --conf spark.sql.adaptive.skewJoin.enabled=true \
      "${APP_DIR}/customer360_skew_join.py" "${RUN_DATE}" ;;
  train)
    submit fraud_model_training "${COMMON[@]}" --name "day12-fraud-training-${RUN_DATE}" --queue ml \
      --driver-memory 8g --executor-memory 20g --executor-cores 4 \
      --conf spark.dynamicAllocation.enabled=true --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
      "${APP_DIR}/fraud_model_training.py" ;;
  status)
    yarn application -list -appStates RUNNING | grep -E 'day12-' || echo "no day12 applications running" ;;
  stop)
    # Graceful stop: lets the current micro-batch finish and the checkpoint commit
    for app in $(yarn application -list -appStates RUNNING | awk '/day12-/ {print $1}'); do
      echo "Stopping ${app}"
      yarn application -kill "${app}"
    done ;;
  *)
    echo "Unknown job '${JOB}'. Valid: bronze|silver_gold|scoring|customer360|train|status|stop"; exit 2 ;;
esac

cat <<'CHECKS'
Post-deploy validation (Spark SQL):
  SELECT COUNT(*) FROM delta.`hdfs:///lakehouse/hcl_converged/bronze/payments`;
  SELECT window_start, category, txn_count FROM delta.`hdfs:///lakehouse/hcl_converged/gold/txn_kpis_5m` ORDER BY window_start DESC LIMIT 10;
  SELECT COUNT(*), MAX(scored_at) FROM delta.`hdfs:///lakehouse/hcl_converged/gold/fraud_alerts`;
  kafka-consumer-groups.sh --bootstrap-server broker1.hcl-bigdata.local:9092 --describe --group risk-stream-cg
CHECKS
