#!/usr/bin/env bash
# Milestone 1, Step 1.4 — run on EVERY node (CS-A, CS-B, CS-C).
# Installs JDK 17 (Spark) + JDK 11 (HDFS daemons), creates .venv in the repo
# root and installs the Python deps. Safe to re-run.
#   bash scripts/setup/node_setup.sh
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

echo "== uname"; uname -a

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
echo "Record these three lines in docs/lab_roles.md (they must match on A, B and C):"
echo "  JAVA_HOME=$JAVA_HOME"
echo "  python=$(python -c 'import sys;print(sys.version.split()[0])')  venv=$REPO_ROOT/.venv"
echo "  pyspark=$(python -c 'import pyspark;print(pyspark.__version__)')"
