#!/usr/bin/env bash
# Starts a Spark standalone master or worker in the foreground.
set -euo pipefail

ROLE="${1:-master}"

# Give the current user id a name if it has none (Hadoop refuses nameless users)
if ! whoami > /dev/null 2>&1; then
  echo "spark$(id -u):x:$(id -u):0::/tmp:/bin/bash" >> /etc/passwd
fi

case "$ROLE" in
  master)
    exec spark-class org.apache.spark.deploy.master.Master \
      --host spark-master --port 7077 --webui-port 8080
    ;;
  worker)
    exec spark-class org.apache.spark.deploy.worker.Worker \
      --memory "${SPARK_WORKER_MEMORY:-2g}" \
      --cores "${SPARK_WORKER_CORES:-2}" \
      --webui-port 8081 \
      spark://spark-master:7077
    ;;
  *)
    exec "$@"
    ;;
esac
