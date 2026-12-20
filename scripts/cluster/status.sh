#!/usr/bin/env bash
# Any node: one-screen health check of the cluster.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
echo "This node: $(this_ip)   MASTER_URL=$MASTER_URL   HDFS=$HDFS_URI"
echo "-- Reachability"
for h in "$HOST_A" "$HOST_B" "$HOST_C"; do
  printf '  %-15s ping: ' "$h"; tailscale ping -c 1 --timeout 3s "$h" >/dev/null 2>&1 && echo ok || echo FAIL
done
for p in "$SPARK_MASTER_PORT" "$HDFS_PORT"; do
  printf '  %s:%s ' "$HOST_A" "$p"; nc -z -w 3 "$HOST_A" "$p" && echo open || echo CLOSED
done
echo "-- Spark Master (Alive Workers must be 2)"
curl -s "http://$HOST_A:$SPARK_MASTER_WEBUI_PORT/json/" | "$VENV_PY" -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception: print("  master UI not reachable"); sys.exit()
print("  status:", d.get("status"), "| aliveworkers:", d.get("aliveworkers"), "| cores:", d.get("cores"), "| memory MB:", d.get("memory"))
for w in d.get("workers", []): print("   worker", w["host"], w["state"], "cores", w["cores"], "mem", w["memory"])
for a in d.get("activeapps", []): print("   active app:", a["name"], a["id"])
'
echo "-- HDFS (Live datanodes must be 2)"
"$HADOOP_HOME/bin/hdfs" dfsadmin -fs "$HDFS_URI" -report 2>/dev/null | grep -E "Live datanodes|^Name:|DFS Remaining:" | head -8 || echo "  HDFS not reachable"
echo "-- Java daemons on this node"; jps 2>/dev/null | grep -Ev "Jps" || true
