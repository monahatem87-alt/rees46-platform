#!/usr/bin/env bash
# Submits a Spark job from the Airflow container to the standalone cluster.
# Usage: bash scripts/spark_submit.sh jobs/<job>.py [job args...]
set -euo pipefail

JOB="$1"; shift
cd /opt/project
JOBS_ZIP="$(mktemp -d)/jobs.zip"
python -m zipfile -c "$JOBS_ZIP" jobs

exec spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --deploy-mode client \
  --conf "spark.driver.host=$(hostname)" \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-1g}" \
  --conf "spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-1g}" \
  --conf "spark.executor.cores=1" \
  --conf "spark.cores.max=${SPARK_CORES_MAX:-2}" \
  --conf "spark.hadoop.fs.defaultFS=${HDFS_URL:-hdfs://namenode:8020}" \
  --conf "spark.hadoop.dfs.client.use.datanode.hostname=true" \
  --py-files "$JOBS_ZIP" \
  "$JOB" "$@"
