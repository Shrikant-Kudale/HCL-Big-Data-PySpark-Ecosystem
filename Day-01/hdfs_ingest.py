"""
HCLTech Big Data Practice - Day-01
Programmatic WebHDFS ingestion with retries, checksum verification and a manifest.

Dependencies: pip install hdfs
"""
import argparse
import hashlib
import json
import logging
import os
import time
from datetime import date

from hdfs import InsecureClient
from hdfs.util import HdfsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("hdfs_ingest")

MAX_RETRIES = 4
BACKOFF_SECONDS = 2


def md5_of_file(path: str, chunk: int = 8 * 1024 * 1024) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def md5_of_hdfs(client: InsecureClient, hdfs_path: str, chunk: int = 8 * 1024 * 1024) -> str:
    h = hashlib.md5()
    with client.read(hdfs_path, chunk_size=chunk) as reader:
        for block in reader:
            h.update(block)
    return h.hexdigest()


def upload_with_retry(client, local_path, hdfs_path, replication):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            client.upload(hdfs_path, local_path, overwrite=True, replication=replication, n_threads=1)
            return
        except (HdfsError, OSError) as exc:
            log.warning("Upload attempt %s/%s failed for %s: %s", attempt, MAX_RETRIES, local_path, exc)
            if attempt == MAX_RETRIES:
                raise
            time.sleep(BACKOFF_SECONDS ** attempt)


def ingest_directory(client, local_dir, hdfs_root, replication, run_date):
    raw_dir = f"{hdfs_root}/raw/cdr/dt={run_date}"
    quarantine_dir = f"{hdfs_root}/quarantine/cdr/dt={run_date}"
    client.makedirs(raw_dir, permission="750")
    client.makedirs(quarantine_dir, permission="750")

    manifest = {"run_date": run_date, "files": []}
    for name in sorted(os.listdir(local_dir)):
        local_path = os.path.join(local_dir, name)
        if not os.path.isfile(local_path):
            continue
        target = f"{raw_dir}/{name}"
        size = os.path.getsize(local_path)
        if size == 0:
            client.upload(f"{quarantine_dir}/{name}", local_path, overwrite=True)
            manifest["files"].append({"name": name, "status": "QUARANTINED_EMPTY", "bytes": 0})
            continue

        local_md5 = md5_of_file(local_path)
        upload_with_retry(client, local_path, target, replication)
        remote_md5 = md5_of_hdfs(client, target)
        status = "OK" if local_md5 == remote_md5 else "CHECKSUM_MISMATCH"
        if status != "OK":
            client.rename(target, f"{quarantine_dir}/{name}")
        remote = client.status(target if status == "OK" else f"{quarantine_dir}/{name}")
        manifest["files"].append({
            "name": name,
            "status": status,
            "bytes": size,
            "md5": local_md5,
            "blockSize": remote["blockSize"],
            "replication": remote["replication"],
        })
        log.info("%s -> %s (%s)", name, status, size)

    with client.write(f"{raw_dir}/_MANIFEST.json", overwrite=True, encoding="utf-8") as writer:
        json.dump(manifest, writer, indent=2)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest local CDR files into HDFS via WebHDFS")
    parser.add_argument("--namenode-http", default="http://nn1.hcl-bigdata.local:9870")
    parser.add_argument("--user", default="etl_svc")
    parser.add_argument("--local-dir", required=True)
    parser.add_argument("--hdfs-root", default="/data/telecom")
    parser.add_argument("--replication", type=int, default=3)
    parser.add_argument("--run-date", default=date.today().isoformat())
    args = parser.parse_args()

    hdfs_client = InsecureClient(args.namenode_http, user=args.user)
    result = ingest_directory(hdfs_client, args.local_dir, args.hdfs_root, args.replication, args.run_date)
    failed = [f for f in result["files"] if f["status"] != "OK"]
    log.info("Ingested %d files, %d flagged", len(result["files"]), len(failed))
    raise SystemExit(1 if failed else 0)
