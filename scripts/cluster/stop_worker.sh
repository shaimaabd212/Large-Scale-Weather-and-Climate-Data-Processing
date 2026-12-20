#!/usr/bin/env bash
# Run on CS-B / CS-C: stop Spark Worker (and DataNode unless --spark-only).
# The Milestone 5 failure drill uses:  bash scripts/cluster/stop_worker.sh --spark-only
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
"$SPARK_HOME/sbin/stop-worker.sh" || true
if [[ "${1:-}" != "--spark-only" ]]; then
  "$HADOOP_HOME/bin/hdfs" --daemon stop datanode || true
fi
