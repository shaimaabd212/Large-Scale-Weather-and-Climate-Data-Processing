#!/usr/bin/env bash
# Milestone 4, Step 4.1 — SOURCE this on CS-A before running the pipeline:
#   source .venv/bin/activate
#   source scripts/cluster/driver_env.sh
#   python scripts/run_project.py
# Undo (back to local tests):  unset BD05_ALLOW_CLUSTER BD05_SPARK_MASTER BD05_DRIVER_HOST BD05_LAKE_URI
_BD05_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a; source "$_BD05_ROOT/config/cluster.env"; set +a
export JAVA_HOME="${SPARK_JAVA_HOME}"
export BD05_ALLOW_CLUSTER=1
export BD05_SPARK_MASTER="spark://${HOST_A}:${SPARK_MASTER_PORT}"
export BD05_DRIVER_HOST="${HOST_A}"
export BD05_LAKE_URI="hdfs://${HOST_A}:${HDFS_PORT}${HDFS_LAKE_PATH}"
echo "BD05 cluster env: master=$BD05_SPARK_MASTER driver_host=$BD05_DRIVER_HOST lake=$BD05_LAKE_URI"
