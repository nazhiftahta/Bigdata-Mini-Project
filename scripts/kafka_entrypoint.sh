#!/bin/bash
set -e
KAFKA_HOME=${KAFKA_HOME:-/usr/local/kafka}
DATA_DIR=${DATA_DIR:-/var/lib/kafka}
CONF_DIR=${CONF_DIR:-/tmp}
ZK_DIR=$DATA_DIR/zookeeper
LOG_DIRS=$DATA_DIR/logs
mkdir -p "$ZK_DIR" "$LOG_DIRS"

cat > "$CONF_DIR/zookeeper.properties" <<EOF
dataDir=$ZK_DIR
clientPort=2181
maxClientCnxns=0
admin.enableServer=false
EOF

cat > "$CONF_DIR/server.properties" <<EOF
broker.id=0
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://kafka:9092
log.dirs=$LOG_DIRS
zookeeper.connect=localhost:2181
zookeeper.connection.timeout.ms=18000
num.partitions=2
auto.create.topics.enable=false
delete.topic.enable=true
offsets.topic.num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.retention.hours=168
num.network.threads=2
num.io.threads=4
EOF

echo "[kafka-entrypoint] start ZooKeeper"
KAFKA_HEAP_OPTS="-Xmx128m" "$KAFKA_HOME/bin/zookeeper-server-start.sh" "$CONF_DIR/zookeeper.properties" > "$DATA_DIR/zookeeper.out" 2>&1 &

echo "[kafka-entrypoint] tunggu ZooKeeper di localhost:2181"
for i in $(seq 1 60); do
  if (echo > /dev/tcp/localhost/2181) 2>/dev/null; then echo "[kafka-entrypoint] ZooKeeper siap"; break; fi
  if [ "$i" = 60 ]; then echo "[kafka-entrypoint] ZooKeeper GAGAL start"; tail -30 "$DATA_DIR/zookeeper.out"; exit 1; fi
  sleep 1
done

echo "[kafka-entrypoint] start Kafka"
exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF_DIR/server.properties"