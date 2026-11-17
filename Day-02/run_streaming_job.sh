#!/usr/bin/env bash
# Submits the log-frequency Hadoop Streaming job to YARN.
set -euo pipefail

RUN_DATE="${1:-2026-11-17}"
INPUT="/data/bank/raw/access_logs/dt=${RUN_DATE}"
OUTPUT="/data/bank/curated/log_frequency/dt=${RUN_DATE}"
STREAMING_JAR="${STREAMING_JAR:-$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar}"
REDUCERS="${REDUCERS:-24}"

hdfs dfs -rm -r -f -skipTrash "${OUTPUT}"

hadoop jar ${STREAMING_JAR} \
  -D mapreduce.job.name="log-frequency-${RUN_DATE}" \
  -D mapreduce.job.queuename=etl \
  -D mapreduce.job.reduces="${REDUCERS}" \
  -D mapreduce.map.memory.mb=3072 \
  -D mapreduce.reduce.memory.mb=4096 \
  -D mapreduce.task.io.sort.mb=512 \
  -D mapreduce.map.output.compress=true \
  -D mapreduce.map.output.compress.codec=org.apache.hadoop.io.compress.SnappyCodec \
  -D mapreduce.map.speculative=true \
  -D stream.num.map.output.key.fields=1 \
  -D mapreduce.partition.keypartitioner.options=-k1,1 \
  -partitioner org.apache.hadoop.mapred.lib.KeyFieldBasedPartitioner \
  -files mapper_log_freq.py,reducer_log_freq.py \
  -mapper "python3 mapper_log_freq.py" \
  -combiner "python3 reducer_log_freq.py" \
  -reducer "python3 reducer_log_freq.py" \
  -input "${INPUT}" \
  -output "${OUTPUT}"

echo "Top 20 keys:"
hdfs dfs -cat "${OUTPUT}"/part-* | sort -t$'\t' -k2,2nr | head -n 20
