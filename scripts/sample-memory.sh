#!/bin/sh
# Sample Kiri broker memory/CPU while a benchmark runs.
# Usage: sh scripts/sample-memory.sh [count] [interval_seconds]
set -eu
COUNT="${1:-40}"
INTERVAL="${2:-20}"
export DOCKER_HOST="${DOCKER_HOST:-unix:///run/kiri/docker.sock}"
i=0
while [ "$i" -lt "$COUNT" ]; do
    date +%H:%M:%S
    docker stats --no-stream \
        --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' \
        mq-broker-1 mq-broker-2 mq-broker-3 2>/dev/null || true
    i=$((i + 1))
    sleep "$INTERVAL"
done
