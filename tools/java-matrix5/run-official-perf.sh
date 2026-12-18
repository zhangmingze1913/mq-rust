#!/usr/bin/env bash
# Compare the official RocketMQ 5.5.1 proxy with mq-rs using the same Java 5.x
# client (tools/java-matrix5 Perf5). Starts a fresh official namesrv, broker and
# proxy on localhost, creates the topic/group, runs Perf5 and stops everything.
#
# Usage: COUNT=10000 tools/java-matrix5/run-official-perf.sh
# Prerequisite: RocketMQ 5.5.1 binary distribution at $ROCKETMQ_BIN
#               (default /root/rocketmq-5.5.1-bin), JDK 17+, Maven.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BIN=${ROCKETMQ_BIN:-/root/rocketmq-5.5.1-bin}
JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export JAVA_HOME
export PATH="$JAVA_HOME/bin:$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export ROCKETMQ_HOME="$BIN"
DIR=/tmp/rmq-official-perf
COUNT=${COUNT:-10000}

bash "$ROOT/scripts/clean-test-env.sh" >/dev/null 2>&1 || true
rm -rf "$DIR"
mkdir -p "$DIR/store"
cat >"$DIR/broker.conf" <<'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerIP1=127.0.0.1
listenPort=10911
namesrvAddr=127.0.0.1:9876
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true
storePathRootDir=/tmp/rmq-official-perf/store
storePathCommitLog=/tmp/rmq-official-perf/store/commitlog
enablePropertyFilter=true
EOF
cat >"$DIR/rmq-proxy.json" <<'EOF'
{"rocketMQClusterName":"DefaultCluster","grpcServerPort":18081,"remotingListenPort":18080,"tlsTestModeEnable":true}
EOF

cleanup() {
    for f in "$DIR"/*.pid; do
        [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true
    done
    wait 2>/dev/null || true
}
trap cleanup EXIT

cd "$BIN" || exit 1
sh bin/mqnamesrv >"$DIR/namesrv.log" 2>&1 &
echo $! >"$DIR/namesrv.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/9876) 2>/dev/null && break
    sleep 0.2
done
sh bin/mqbroker -n 127.0.0.1:9876 -c "$DIR/broker.conf" >"$DIR/broker.log" 2>&1 &
echo $! >"$DIR/broker.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/10911) 2>/dev/null && break
    sleep 0.2
done
for _ in $(seq 1 40); do
    if sh bin/mqadmin clusterList -n 127.0.0.1:9876 2>/dev/null | grep -q 'broker-a'; then
        break
    fi
    sleep 1
done
sh bin/mqproxy -n 127.0.0.1:9876 -pc "$DIR/rmq-proxy.json" -pm cluster >"$DIR/proxy.log" 2>&1 &
echo $! >"$DIR/proxy.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/18081) 2>/dev/null && break
    sleep 0.2
done
sleep 2
if ! ss -ltn 2>/dev/null | grep -q ':18081'; then
    echo "official proxy failed to start:" >&2
    tail -20 "$DIR/proxy.log" >&2
    exit 1
fi
sh bin/mqadmin updateTopic -n 127.0.0.1:9876 -c DefaultCluster \
    -t official-perf5-topic -r 4 -w 4 >"$DIR/create_topic.log" 2>&1 || true
sh bin/mqadmin updateSubGroup -n 127.0.0.1:9876 -c DefaultCluster \
    -g official-perf5-group >"$DIR/create_group.log" 2>&1 || true

cd "$ROOT/tools/java-matrix5" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.Perf5 "127.0.0.1:18081" official-perf5-topic official-perf5-group "$COUNT"
