#!/usr/bin/env bash
# Run on CS-A: stop Spark Master and HDFS NameNode.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
"$SPARK_HOME/sbin/stop-master.sh" || true
"$HADOOP_HOME/bin/hdfs" --daemon stop namenode || true
