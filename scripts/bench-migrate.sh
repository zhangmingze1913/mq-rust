#!/usr/bin/env bash
# R697: million-message migration benchmark:
#   mq-rust store -> 4.9.8 CommitLog (export) -> new mq-rust store (import)
# and then cold-start the imported store in replay and lazy modes.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
MESSAGES=${1:-1000000}
SRC=${SRC:-/tmp/migrate-bench-src}
DST=${DST:-/tmp/migrate-bench-dst}
FILE=${FILE:-/tmp/migrate-bench-4x.log}
LOG=${LOG:-/tmp/migrate-bench.log}

rm -rf "$SRC" "$DST" "$FILE"
cd "$ROOT"
cargo build -q -p mq-broker --bins

{
    echo "== 1. seed mq-rust store"
    ./target/debug/bench-store --store-root "$SRC" --messages "$MESSAGES" --batch 1000

    echo "== 2. export to 4.9.8 CommitLog"
    start=$(date +%s%3N)
    ./target/debug/migrate-4x --store-root "$SRC" --export-4x "$FILE" \
        --queue-nums 4 --shards 4 > /dev/null
    end=$(date +%s%3N)
    echo "export ms=$((end - start)) size=$(stat -c %s "$FILE")"

    echo "== 3. import 4.9.8 CommitLog"
    start=$(date +%s%3N)
    ./target/debug/migrate-4x --commitlog "$FILE" --store-root "$DST" \
        --queue-nums 4 --shards 4 > /dev/null
    end=$(date +%s%3N)
    echo "import ms=$((end - start)) rate=$(( MESSAGES * 1000 / (end - start) ))/s"

    echo "== 4. cold start imported store (replay)"
    ./target/debug/bench-store --store-root "$DST" --open-only
    echo "== 5. cold start imported store (lazy)"
    ./target/debug/bench-store --store-root "$DST" --open-only --lazy-open

    echo "== 6. sizes"
    du -sh "$SRC" "$DST" "$FILE"
} 2>&1 | tee "$LOG"
echo "MIGRATE_BENCH_DONE"
