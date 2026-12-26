#!/bin/bash
set -e

ROLE="${NODE_ROLE:?NODE_ROLE belum diset}"
echo "[entrypoint] $(hostname) mulai sebagai: $ROLE"
rm -f /tmp/hadoop-*.pid

if [ "$ROLE" = "master" ]; then
  NN_DIR=/home/praktikan/hdfs/namenode
  # Format NameNode hanya pada start pertama (volume masih kosong)
  if [ ! -f "$NN_DIR/current/VERSION" ]; then
    echo "[entrypoint] Volume NameNode kosong -> format NameNode"
    hdfs namenode -format -force -nonInteractive
  fi
  hdfs --daemon start namenode
  hdfs --daemon start secondarynamenode
  yarn --daemon start resourcemanager
else
  # Tunggu NameNode siap menerima koneksi di master:8020
  until (echo > /dev/tcp/master/8020) 2>/dev/null; do
    echo "[entrypoint] menunggu NameNode (master:8020)..."
    sleep 3
  done
  hdfs --daemon start datanode
  yarn --daemon start nodemanager
fi

echo "[entrypoint] daemon dijalankan, container tetap hidup"
sleep 5
exec tail -F "$HADOOP_HOME"/logs/*.log