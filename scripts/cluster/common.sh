#!/usr/bin/env bash
# Shared helpers for the cluster scripts. Source it; do not run it.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck disable=SC1091
set -a; source "$REPO_ROOT/config/cluster.env"; set +a

# Arch-aware JDK paths (amd64 laptops; also covers arm64)
if [[ ! -d "$SPARK_JAVA_HOME" ]]; then
  SPARK_JAVA_HOME="$(ls -d /usr/lib/jvm/java-17-openjdk-* 2>/dev/null | head -1 || true)"
fi
if [[ ! -d "$HADOOP_JAVA_HOME" ]]; then
  HADOOP_JAVA_HOME="$(ls -d /usr/lib/jvm/java-11-openjdk-* 2>/dev/null | head -1 || true)"
fi

MASTER_URL="spark://${HOST_A}:${SPARK_MASTER_PORT}"
HDFS_URI="hdfs://${HOST_A}:${HDFS_PORT}"
# /opt/bd05 is the repo on every node (a symlink on Codespaces): same python path everywhere
if [[ -x /opt/bd05/.venv/bin/python ]]; then VENV_PY=/opt/bd05/.venv/bin/python
else VENV_PY="$REPO_ROOT/.venv/bin/python"; fi

log()  { printf '\033[1;34m[bd05]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[bd05] WARN:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31m[bd05] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# This node's Tailscale IP (the address other nodes use to reach us)
this_ip() {
  if command -v tailscale >/dev/null 2>&1 && tailscale ip -4 >/dev/null 2>&1; then
    tailscale ip -4 | head -1
  else
    die "Tailscale is not up on this node. Run: sudo tailscale up --authkey=<key> --hostname=<name>"
  fi
}

require_placeholders_filled() {
  if [[ "$HOST_A" == 100.0.0.1 ]]; then
    die "config/cluster.env still has placeholder IPs. Put the real 'tailscale ip -4' values in, commit, and git pull on every node."
  fi
}

# Download an Apache release file. The CDN (current releases) is fast;
# archive.apache.org (all releases) is heavily throttled, so it's only a fallback.
#   fetch_apache spark/spark-4.3.0/spark-4.3.0-bin-hadoop3.tgz /opt/spark.tgz
fetch_apache() {
  local rel="$1" out="$2" base stall
  for base in https://dlcdn.apache.org https://archive.apache.org/dist; do
    log "Downloading $base/$rel"
    # CDN: give up if stuck below 50 KB/s for 30 s; archive: always slow, so no limit
    stall=(); [[ "$base" == *dlcdn* ]] && stall=(--speed-limit 51200 --speed-time 30)
    if sudo curl -fL --connect-timeout 20 --retry 3 "${stall[@]}" -o "$out" "$base/$rel"; then return 0; fi
    warn "Download from $base failed; trying the next mirror"
  done
  die "Could not download $rel"
}
