#!/usr/bin/env bash
# Milestone 1, Step 1.4 — run on EVERY node (inside WSL Ubuntu on each laptop).
# Installs JDK 17 (Spark) + JDK 11 (HDFS daemons) + Tailscale, creates
# /opt/bdcache, the .venv in the repo root, and installs the Python deps.
# Safe to re-run.
#   bash scripts/setup/node_setup.sh
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

echo "== uname"; uname -a

# Executors start /opt/bd05/.venv/bin/python (the driver's python on A), so
# /opt/bd05 must be the repo on EVERY node — laptop (WSL) or Codespace.
case "$REPO_ROOT" in
  /opt/bd05) ;;
  /workspaces/*)
    # Codespace: repo lives in /workspaces/<repo>; expose it as /opt/bd05 too
    if [[ ! -e /opt/bd05 ]]; then sudo ln -s "$REPO_ROOT" /opt/bd05; fi
    echo "Codespace: /opt/bd05 -> $(readlink -f /opt/bd05)"
    ;;
  *) echo "WARNING: repo is at $REPO_ROOT. Clone it to /opt/bd05 on every laptop (see docs/STEP_BY_STEP.md)." >&2 ;;
esac

echo "== apt: JDK 17 + JDK 11 + tools"
sudo apt-get update -y
sudo apt-get install -y openjdk-17-jdk-headless openjdk-11-jre-headless \
  python3-venv python3-pip curl netcat-openbsd

JAVA17="$(ls -d /usr/lib/jvm/java-17-openjdk-* | head -1)"
if ! grep -q "BD05 java" ~/.bashrc; then
  {
    echo "# BD05 java"
    echo "export JAVA_HOME=$JAVA17"
    echo 'export PATH=$JAVA_HOME/bin:$PATH'
  } >> ~/.bashrc
fi
export JAVA_HOME="$JAVA17"; export PATH="$JAVA_HOME/bin:$PATH"
java -version

echo "== Shared data folder /opt/bdcache (same path on every node)"
sudo mkdir -p /opt/bdcache
sudo chown "$(id -u):$(id -g)" /opt/bdcache
# .env is read by src/bd05/config.py (git-ignored): raw cache + workdir in /opt
cat > .env <<'ENV'
BD05_RAW_CACHE=/opt/bdcache/ghcn
BD05_WORKDIR=/opt/bdcache/bd05/workdir
ENV

echo "== Tailscale (private network between the three laptops)"
if ! command -v tailscale >/dev/null 2>&1; then
  curl -fsSL https://tailscale.com/install.sh | sh
fi

echo "== Python venv (.venv in repo root — same absolute path on A/B/C)"
python3 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
pip install -U pip wheel
pip install -r requirements.txt
pip install -e . --no-deps
python -c "import pyspark, sys; print('pyspark', pyspark.__version__, '| python', sys.version.split()[0])"
python -c "from bd05.spark_session import build_spark; print('bd05 import ok')"

echo
echo "Next: sudo tailscale up --authkey=<key from A> --hostname=bd05-a|b|c ; then tailscale ip -4"
echo "Record these three lines in docs/lab_roles.md (they must match on A, B and C):"
echo "  JAVA_HOME=$JAVA_HOME"
echo "  python=$(python -c 'import sys;print(sys.version.split()[0])')  venv=$REPO_ROOT/.venv"
echo "  pyspark=$(python -c 'import pyspark;print(pyspark.__version__)')"
