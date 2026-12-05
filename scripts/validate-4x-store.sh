#!/usr/bin/env bash
# Start a real Apache RocketMQ 4.9.8 namesrv + broker, let the 4.9.8 SDK write
# messages, stop it, and verify migrate-4x can parse the resulting real
# commitlog data directory.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/rmq4-real}
HOME_DIR="$WORK/home"
STORE="$WORK/store"
rm -rf "$WORK"
mkdir -p "$HOME_DIR/conf" "$STORE"

cd "$ROOT/tools/rmq4-broker"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"

cat > "$HOME_DIR/conf/logback_namesrv.xml" <<'EOF'
<configuration>
  <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
    <encoder><pattern>%d %p %c - %m%n</pattern></encoder>
  </appender>
  <root level="INFO"><appender-ref ref="STDOUT"/></root>
</configuration>
EOF
cp "$HOME_DIR/conf/logback_namesrv.xml" "$HOME_DIR/conf/logback_broker.xml"

cat > "$WORK/broker.conf" <<EOF
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
deleteWhen=04
fileReservedTime=48
brokerRole=ASYNC_MASTER
flushDiskType=ASYNC_FLUSH
listenPort=10911
storePathRootDir=$STORE
storePathCommitLog=$STORE/commitlog
autoCreateTopicEnable=true
namesrvAddr=127.0.0.1:9876
EOF

JAVA_OPTS=${JAVA_OPTS:---add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/jdk.internal.ref=ALL-UNNAMED}

nohup java $JAVA_OPTS -Drocketmq.home.dir="$HOME_DIR" \
  -Dlogback.configurationFile="$HOME_DIR/conf/logback_namesrv.xml" \
  -cp "$CP" org.apache.rocketmq.namesrv.NamesrvStartup > "$WORK/namesrv.log" 2>&1 &
NS_PID=$!
sleep 4
nohup java $JAVA_OPTS -Drocketmq.home.dir="$HOME_DIR" \
  -Dlogback.configurationFile="$HOME_DIR/conf/logback_broker.xml" \
  -cp "$CP" org.apache.rocketmq.broker.BrokerStartup -c "$WORK/broker.conf" > "$WORK/broker.log" 2>&1 &
BROKER_PID=$!
trap 'kill $BROKER_PID $NS_PID 2>/dev/null || true' EXIT

for i in $(seq 1 90); do
  if (exec 3<>/dev/tcp/127.0.0.1/9876) 2>/dev/null && (exec 3<>/dev/tcp/127.0.0.1/10911) 2>/dev/null; then
    echo "4.9.8 broker ready after ${i}s"
    break
  fi
  if ! kill -0 $BROKER_PID 2>/dev/null; then
    echo "broker exited"; tail -30 "$WORK/broker.log"; exit 1
  fi
  sleep 1
done

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
SDK_CP="target/classes:$(cat target/cp.txt)"
java -cp "$SDK_CP" dev.mqrust.RemotingSmoke 127.0.0.1:9876 RealStoreTopic 3

sleep 3
kill $BROKER_PID 2>/dev/null || true
sleep 3
kill -9 $BROKER_PID 2>/dev/null || true
kill $NS_PID 2>/dev/null || true

echo "=== real 4.9.8 commitlog files ==="
find "$STORE/commitlog" -maxdepth 1 -type f | sort | head
cd "$ROOT"
cargo build -q -p mq-broker --bin migrate-4x
./target/debug/migrate-4x --commitlog "$STORE/commitlog" --dry-run | tee "$WORK/migrate.log"
grep -q 'parsed ' "$WORK/migrate.log"
PARSED=$(grep -o 'parsed [0-9]*' "$WORK/migrate.log" | awk '{print $2}')
echo "REAL_STORE_PARSED=$PARSED"
if [ "$PARSED" -lt 3 ]; then
  echo "expected at least 3 parsed messages"
  exit 1
fi

# Closed loop: import the real store into mq-rust, start our broker on it and
# pull the imported messages with the 4.9.8 remoting client (no nameserver).
MR_STORE="$WORK/mqrust-store"
# R743: also import a consumer offset and prove the migration preserves it.
cat > "$WORK/consumerOffset.json" <<'EOF'
{"offsetTable":{"sdk4-import-consumer@RealStoreTopic@0":1}}
EOF
./target/debug/migrate-4x --commitlog "$STORE/commitlog" --store-root "$MR_STORE" --queue-nums 4 \
  --consumer-offset-json "$WORK/consumerOffset.json" | tee "$WORK/import.log"
grep -q 'imported ' "$WORK/import.log"
grep -q 'imported 1 consumer offsets' "$WORK/import.log"
./target/debug/migrate-4x --store-root "$MR_STORE" --queue-nums 4 --print-consumer-offsets | tee "$WORK/offsets.log"
grep -q 'sdk4-import-consumer@RealStoreTopic@0=1' "$WORK/offsets.log"

BROKER_PORT=10961
# A previous failed run may have leaked a broker that still owns the port; the
# new process would exit on the fatal bind error and the pull would hit the old
# broker with a deleted store.
pkill -f "mq-broker --listen 127.0.0.1:${BROKER_PORT}" 2>/dev/null || true
sleep 1
./target/debug/mq-broker \
  --listen "127.0.0.1:${BROKER_PORT}" \
  --advertise-addr "127.0.0.1:${BROKER_PORT}" \
  --store-root "$MR_STORE" \
  --queues 4 \
  --audit-path "$WORK/mqrust-audit.log" \
  --inbox-path "$WORK/mqrust-inbox.log" \
  --metrics-listen 127.0.0.1:0 \
  --admin-listen 127.0.0.1:0 > "$WORK/mqrust-broker.log" 2>&1 &
MQ_BROKER_PID=$!
trap 'kill $BROKER_PID $NS_PID $MQ_BROKER_PID 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do
  if (exec 3<>/dev/tcp/127.0.0.1/${BROKER_PORT}) 2>/dev/null; then break; fi
  sleep 0.2
done

cd "$ROOT/tools/sdk-smoke-4x"
java -cp "$SDK_CP" dev.mqrust.RawPullSmoke "127.0.0.1:${BROKER_PORT}" RealStoreTopic 4
kill $MQ_BROKER_PID 2>/dev/null || true
wait $MQ_BROKER_PID 2>/dev/null || true

echo "REAL_4X_STORE_OK"
echo "MIGRATE_OFFSETS_OK"
echo "IMPORT_CLOSED_LOOP_OK"
