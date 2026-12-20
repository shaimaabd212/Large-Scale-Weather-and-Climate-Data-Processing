#!/usr/bin/env bash
# Shared storage for the cluster — run on EVERY node (A, B, C).
# Installs Hadoop (HDFS only; no YARN) and writes core-site / hdfs-site.
# A runs the NameNode; B and C run DataNodes (replication 2).
#
# Why HDFS: the guide's "shared data rule" says every executor must see the
# same paths. Copying inputs fixes READS, but Spark executors on B/C also
# WRITE silver/gold into their own local disks, and the driver on A can't see
# those files. HDFS gives all three nodes one shared hdfs://HOST_A:9000/ path.
#   bash scripts/cluster/install_hadoop.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_placeholders_filled
[[ -n "$HADOOP_JAVA_HOME" && -d "$HADOOP_JAVA_HOME" ]] || \
  die "JDK 11 not found — run scripts/setup/node_setup.sh first"

TGZ="hadoop-${HADOOP_VERSION}-lean.tar.gz"
if [[ ! -d "/opt/hadoop-${HADOOP_VERSION}" ]]; then
  log "Downloading $TGZ (~500 MB)"
  sudo curl -fL -o "/opt/$TGZ" \
    "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/${TGZ}"
  sudo tar -xzf "/opt/$TGZ" -C /opt
  sudo rm -f "/opt/$TGZ"
fi
sudo ln -sfn "/opt/hadoop-${HADOOP_VERSION}" "$HADOOP_HOME"
sudo chown -R "$(id -u):$(id -g)" "/opt/hadoop-${HADOOP_VERSION}"

MY_IP="$(this_ip)"
mkdir -p "$HDFS_DATA_DIR/name" "$HDFS_DATA_DIR/data" "$BDCACHE/hadoop-logs"
CONF="$HADOOP_HOME/etc/hadoop"

cat > "$CONF/core-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>${HDFS_URI}</value></property>
</configuration>
EOF

cat > "$CONF/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>${HDFS_REPLICATION}</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://${HDFS_DATA_DIR}/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://${HDFS_DATA_DIR}/data</value></property>
  <!-- NameNode listens on every interface (Tailscale + localhost) -->
  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.http-address</name><value>0.0.0.0:9870</value></property>
  <!-- Tailscale IPs have no reverse DNS: do not require it -->
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.datanode.hostname</name><value>${MY_IP}</value></property>
  <!-- Lab cluster, no HDFS permission checks between users -->
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
EOF

# Hadoop daemons on Java 11, small heaps; logs out of the repo
sed -i '/# BD05 START/,/# BD05 END/d' "$CONF/hadoop-env.sh"
cat >> "$CONF/hadoop-env.sh" <<EOF
# BD05 START
export JAVA_HOME=$HADOOP_JAVA_HOME
export HADOOP_HEAPSIZE_MAX=$HDFS_HEAP
export HADOOP_LOG_DIR=$BDCACHE/hadoop-logs
# BD05 END
EOF

if ! grep -q "BD05 hadoop" ~/.bashrc; then
  {
    echo "# BD05 hadoop"
    echo "export HADOOP_HOME=$HADOOP_HOME"
    echo 'export PATH=$HADOOP_HOME/bin:$PATH'
  } >> ~/.bashrc
fi
log "Hadoop $HADOOP_VERSION installed at $HADOOP_HOME; fs.defaultFS=$HDFS_URI (node IP $MY_IP)"
