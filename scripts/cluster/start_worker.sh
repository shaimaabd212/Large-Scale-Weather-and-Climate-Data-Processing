#!/usr/bin/env bash
# Milestone 3, Step 3.5 — run on B's and C's laptops (inside WSL).
# Starts an HDFS DataNode and a Spark Worker that registers with A's master.
#   bash scripts/cluster/start_worker.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_placeholders_filled
MY_IP="$(this_ip)"
[[ "$MY_IP" != "$HOST_A" ]] || die "This is A's node. Workers run on B and C."

log "Checking that the master is reachable from $MY_IP"
nc -vz -w 5 "$HOST_A" "$SPARK_MASTER_PORT" || die "Cannot reach $HOST_A:$SPARK_MASTER_PORT — is start_master.sh running on A and Tailscale up on both?"
nc -vz -w 5 "$HOST_A" "$HDFS_PORT" || die "Cannot reach NameNode $HOST_A:$HDFS_PORT"

"$HADOOP_HOME/bin/hdfs" --daemon start datanode || true
log "DataNode started (check http://$HOST_A:9870 -> Datanodes)"

# -h: advertise our Tailscale IP so the master, driver and other executors can reach us
"$SPARK_HOME/sbin/start-worker.sh" -h "$MY_IP" "$MASTER_URL"
sleep 5
LOGF="$(ls -t "$SPARK_HOME"/logs/*Worker*.out | head -1)"
if grep -q "Successfully registered with master" "$LOGF"; then
  log "OK: $(grep -m1 'Successfully registered with master' "$LOGF")"
else
  warn "Not registered yet. Last log lines from $LOGF:"; tail -n 20 "$LOGF"
fi
