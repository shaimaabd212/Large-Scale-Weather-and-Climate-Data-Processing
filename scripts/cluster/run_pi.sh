#!/usr/bin/env bash
# Milestone 3, Step 3.6 — run on CS-A once Alive Workers = 2.
# Cluster proof before the BD05 pipeline. Watch Master UI while it runs.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_placeholders_filled
export PYSPARK_PYTHON="$VENV_PY"
mkdir -p "$REPO_ROOT/outputs/benchmarks"
"$SPARK_HOME/bin/spark-submit" --master "$MASTER_URL" --deploy-mode client \
  --conf spark.driver.host="$HOST_A" --conf spark.driver.bindAddress=0.0.0.0 \
  "$SPARK_HOME/examples/src/main/python/pi.py" "${1:-10}" 2>&1 | tee "$REPO_ROOT/outputs/benchmarks/pi_cluster.log" | grep -E "Pi is roughly|Executor added|ERROR" || true
log "Full log: outputs/benchmarks/pi_cluster.log"
