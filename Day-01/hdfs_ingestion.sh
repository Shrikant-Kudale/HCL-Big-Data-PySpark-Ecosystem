#!/usr/bin/env bash
# HCLTech Big Data Practice - Day-01: HDFS ingestion & health automation
set -euo pipefail

RUN_DATE="${1:-$(date +%F)}"
LOCAL_LANDING="${LOCAL_LANDING:-/mnt/landing/telecom/cdr}"
HDFS_RAW="/data/telecom/raw/cdr/dt=${RUN_DATE}"
HDFS_QUARANTINE="/data/telecom/quarantine/cdr/dt=${RUN_DATE}"
REPLICATION="${REPLICATION:-3}"

log() { echo "[$(date '+%F %T')] $*"; }

log "Preparing HDFS directory tree"
hdfs dfs -mkdir -p "${HDFS_RAW}" "${HDFS_QUARANTINE}" /data/telecom/curated /data/telecom/tmp
hdfs dfs -chmod -R 750 /data/telecom
hdfs dfs -chown -R etl_svc:telecom_data /data/telecom

log "Setting quotas (namespace: 5M objects, space: 500 TB incl. replication)"
hdfs dfsadmin -setQuota 5000000 /data/telecom
hdfs dfsadmin -setSpaceQuota 500t /data/telecom

log "Uploading CDR files from ${LOCAL_LANDING}"
shopt -s nullglob
for f in "${LOCAL_LANDING}"/*.csv "${LOCAL_LANDING}"/*.csv.gz; do
  base="$(basename "$f")"
  if [[ ! -s "$f" ]]; then
    log "Empty file $base -> quarantine"
    hdfs dfs -put -f "$f" "${HDFS_QUARANTINE}/${base}"
    continue
  fi
  local_md5="$(md5sum "$f" | awk '{print $1}')"
  hdfs dfs -put -f -d "$f" "${HDFS_RAW}/${base}._COPYING_OK"
  hdfs dfs -mv "${HDFS_RAW}/${base}._COPYING_OK" "${HDFS_RAW}/${base}"
  hdfs_md5="$(hdfs dfs -cat "${HDFS_RAW}/${base}" | md5sum | awk '{print $1}')"
  if [[ "$local_md5" != "$hdfs_md5" ]]; then
    log "CHECKSUM MISMATCH for $base - moving to quarantine"
    hdfs dfs -mv "${HDFS_RAW}/${base}" "${HDFS_QUARANTINE}/${base}"
  fi
done

log "Applying replication factor ${REPLICATION} and snapshot protection"
hdfs dfs -setrep -w "${REPLICATION}" "${HDFS_RAW}"
hdfs dfsadmin -allowSnapshot /data/telecom/raw/cdr || true
hdfs dfs -createSnapshot /data/telecom/raw/cdr "snap_${RUN_DATE}" || true

log "Health checks"
hdfs dfs -du -h -s "${HDFS_RAW}"
hdfs dfs -count -q -h /data/telecom
hdfs fsck "${HDFS_RAW}" -files -blocks -locations -racks | tail -n 25
hdfs dfsadmin -report | head -n 20
yarn node -list -all | head -n 20

log "Optional cross-cluster DR copy (set DR_NN to enable)"
if [[ -n "${DR_NN:-}" ]]; then
  hadoop distcp -update -skipcrccheck -m 40 -bandwidth 100 "${HDFS_RAW}" "hdfs://${DR_NN}:8020${HDFS_RAW}"
fi
log "Ingestion complete for ${RUN_DATE}"
