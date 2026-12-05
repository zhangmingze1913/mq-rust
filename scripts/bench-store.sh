#!/usr/bin/env bash
# R675: bulk append + cold-open benchmark (replay vs snapshot).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
MESSAGES=${1:-500000}
STORE=${STORE:-/tmp/bench-store}
LOG=${LOG:-/tmp/bench-store.log}

rm -rf "$STORE"
cd "$ROOT"
cargo build -q -p mq-broker --bin bench-store

{
    echo "== append"
    ./target/debug/bench-store --store-root "$STORE" --messages "$MESSAGES" --batch 1000
    echo "== cold open without snapshot (commitlog replay)"
    ./target/debug/bench-store --store-root "$STORE" --open-only
    echo "== checkpoint (writes snapshot.bin)"
    ./target/debug/bench-store --store-root "$STORE" --messages 0 --checkpoint
    echo "== cold open with snapshot"
    ./target/debug/bench-store --store-root "$STORE" --open-only
    echo "== cold open lazy (CQ index only)"
    ./target/debug/bench-store --store-root "$STORE" --open-only --lazy-open
    echo "== store size"
    du -sh "$STORE"
} 2>&1 | tee "$LOG"
