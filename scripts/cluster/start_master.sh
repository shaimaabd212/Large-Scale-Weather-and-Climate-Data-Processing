#!/usr/bin/env bash
# Milestone 3, Step 3.4 — run on CS-A only.
# Starts the HDFS NameNode (formats it the first time) and the Spark Master.
#   bash scripts/cluster/start_master.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_placeholders_filled
MY_IP="$(this_ip)"
[[ "$MY_IP" == "$HOST_A" ]] || die "This node is $MY_IP but HOST_A=$HOST_A. Run this on CS-A."

if [[ ! -d "$HDFS_DATA_DIR/name/current" ]]; then
  log "First start: formatting the HDFS NameNode"
  "$HADOOP_HOME/bin/hdfs" namenode -format -nonInteractive -force
fi
"$HADOOP_HOME/bin/hdfs" --daemon start namenode || true
log "NameNode UI: http://$HOST_A:9870 (Codespaces: Ports tab -> 9870)"

"$SPARK_HOME/sbin/start-master.sh"
sleep 3
log "Spark Master: $MASTER_URL"
log "Master UI:    http://$HOST_A:$SPARK_MASTER_WEBUI_PORT (Codespaces: Ports tab -> 8080). Alive Workers = 0 until B/C start."
curl -s "http://127.0.0.1:$SPARK_MASTER_WEBUI_PORT/json/" | head -c 400; echo
