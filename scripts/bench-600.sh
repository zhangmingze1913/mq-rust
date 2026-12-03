#!/bin/sh
# Reproducible 600s benchmark for MQ-rust.
# Env:
#   SECONDS=600 TOPIC=bench SECONDS
#   FRESH=1           recreate containers/volumes
#   CAP=32            MQ_COMMIT_COALESCE_MAX
#   NOWAIT=1          MQ_SEND_WAIT_APPLIED=0
#   ASYNC=1           --index-log-async
#   ELECTION_MIN=15000 ELECTION_MAX=30000
#   SNAPSHOT=60       --raft-snapshot-interval-secs
#   BROKER_IMAGE=mq-rust:latest CLIENT_IMAGE=mq-rust-test:latest
set -eu

SECONDS=${SECONDS:-600}
TOPIC=${TOPIC:-bench}
CAP=${CAP:-32}
NOWAIT=${NOWAIT:-0}
ASYNC=${ASYNC:-0}
ELECTION_MIN=${ELECTION_MIN:-15000}
ELECTION_MAX=${ELECTION_MAX:-30000}
SNAPSHOT=${SNAPSHOT:-60}
FRESH=${FRESH:-0}
BROKER_IMAGE=${BROKER_IMAGE:-mq-rust:latest}
CLIENT_IMAGE=${CLIENT_IMAGE:-mq-rust-test:latest}
NET=mqbench
OUT=${OUT:-bench}
CPUSET=${CPUSET:-}
CLIENT_CPUSET=${CLIENT_CPUSET:-}
BROKER_CPUSET_FLAG=""
CLIENT_CPUSET_FLAG=""
[ -n "$CPUSET" ] && BROKER_CPUSET_FLAG="--cpuset-cpus=$CPUSET"
[ -n "$CLIENT_CPUSET" ] && CLIENT_CPUSET_FLAG="--cpuset-cpus=$CLIENT_CPUSET"
mkdir -p "$OUT"

if [ "$FRESH" = "1" ]; then
  docker rm -f mqbench-ns mqbench-1 mqbench-2 mqbench-3 >/dev/null 2>&1 || true
  docker volume rm mqbench-1 mqbench-2 mqbench-3 >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
fi
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

docker rm -f mqbench-ns mqbench-1 mqbench-2 mqbench-3 >/dev/null 2>&1 || true
docker run -d --name mqbench-ns --network "$NET" --network-alias mqbench-ns \
  --entrypoint /usr/local/bin/mq-namesrv "$BROKER_IMAGE" \
  --listen 0.0.0.0:9877 --admin-listen 0.0.0.0:9878 --cluster DefaultCluster \
  --broker-name bench --broker-addr mqbench-1:10921 --queues 8 --controller-ttl-ms 45000 >/dev/null

ASYNC_FLAG=""
[ "$ASYNC" = "1" ] && ASYNC_FLAG="--index-log-async"
for id in 1 2 3; do
  docker volume create "mqbench-$id" >/dev/null
  docker run -d --name "mqbench-$id" $BROKER_CPUSET_FLAG -v "mqbench-$id:/data" --network "$NET" \
    --network-alias "mqbench-$id" \
    -e MQ_COMMIT_COALESCE_MAX="$CAP" \
    -e MQ_SEND_WAIT_APPLIED=$([ "$NOWAIT" = "1" ] && echo 0 || echo 1) \
    -e MQ_RAFT_ELECTION_MIN_MS="$ELECTION_MIN" \
    -e MQ_RAFT_ELECTION_MAX_MS="$ELECTION_MAX" \
    "$BROKER_IMAGE" \
    --listen 0.0.0.0:10921 --namesrv mqbench-ns:9877 --namesrv-admin mqbench-ns:9878 \
    --queues 8 --commitlog-shards 1 --group-commit $ASYNC_FLAG \
    --store-root /data --raft-listen 0.0.0.0:19301 --raft-id "$id" \
    --raft-peers 1@mqbench-1:19301,2@mqbench-2:19301,3@mqbench-3:19301 \
    --advertise "mqbench-$id:10921" --metrics-listen 0.0.0.0:9090 \
    --admin-listen 0.0.0.0:9091 --trace-enabled=false \
    --raft-snapshot-interval-secs "$SNAPSHOT" \
    --controller-url http://mqbench-ns:9878 --controller-heartbeat-ms 30000 >/dev/null
done

echo "waiting for raft leader..."
sleep 45
attempt=1
while [ "$attempt" -le 3 ]; do
  timeout $((SECONDS + 180)) docker run --rm --name bench-client $CLIENT_CPUSET_FLAG --network "$NET" \
    --entrypoint java "$CLIENT_IMAGE" \
    -cp "/app/out:/app/lib/*" MqRustFullLink mqbench-ns:9877 "$TOPIC" 2 4 \
    "$SECONDS" 256 3000 2>&1 | tee "$OUT/$TOPIC-$SECONDS.txt" | tail -1 || true
  docker rm -f bench-client >/dev/null 2>&1 || true
  if grep -q 'FULL_LINK_RESULT' "$OUT/$TOPIC-$SECONDS.txt"; then
    break
  fi
  echo "client attempt $attempt failed, retrying..."
  attempt=$((attempt + 1))
  sleep 10
done

{
  echo "config: SECONDS=$SECONDS CAP=$CAP NOWAIT=$NOWAIT ASYNC=$ASYNC ELECTION=$ELECTION_MIN/$ELECTION_MAX SNAPSHOT=$SNAPSHOT"
  echo "result:"
  cat "$OUT/$TOPIC-$SECONDS.txt"
  echo "rpc_timeouts: $(docker logs mqbench-1 2>&1 | grep -c 'raft rpc timeout' || true)"
  for id in 1 2 3; do
    echo "state-$id: $(docker run --rm --network "$NET" busybox:latest wget -qO- "http://mqbench-$id:9091/raft/state" 2>/dev/null || true)"
  done
} | tee "$OUT/summary.txt"
