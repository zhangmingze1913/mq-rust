#!/bin/bash
# Repeat a benchmark N times on a fresh broker and print per-mode medians.
#
#   scripts/bench-repeat.sh mqrust|rocketmq [mode] [size] [count] [threads] [repeats]
#
# Each iteration starts a fresh namesrv+broker (own port and store), so the
# consume numbers are not polluted by earlier runs.
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENGINE=${1:-mqrust}
MODE=${2:-all}
SIZE=${3:-1024}
COUNT=${4:-20000}
THREADS=${5:-4}
REPEATS=${6:-3}
BASE_PORT=${BASE_PORT:-22000}

RESULTS=/tmp/bench-repeat-${ENGINE}-$$.jsonl
: > "$RESULTS"

for i in $(seq 1 "$REPEATS"); do
    PORT=$((BASE_PORT + (i - 1) * 40))
    echo "== $ENGINE run $i/$REPEATS (namesrv $PORT)" >&2
    bash "$ROOT/scripts/bench-${ENGINE}.sh" "$PORT" "$MODE" "$SIZE" "$COUNT" "$THREADS" \
        2>>"/tmp/bench-repeat-${ENGINE}.err" | grep '^{' >> "$RESULTS"
done

echo "== results ($ENGINE, mode=$MODE, size=$SIZE, count=$COUNT, threads=$THREADS, runs=$REPEATS)"
cat "$RESULTS"

awk -F'[:,}]' '
{
    mode = ""; tps = ""; p50 = ""; p99 = ""; p999 = ""; ok = 0; failed = 0;
    for (i = 1; i <= NF; i++) {
        gsub(/"/, "", $i);
        if ($i == "mode") mode = $(i + 2);
        if ($i == "tps") tps = $(i + 2);
        if ($i == "p50_us") p50 = $(i + 2);
        if ($i == "p99_us") p99 = $(i + 2);
        if ($i == "p999_us") p999 = $(i + 2);
        if ($i == "ok") ok = $(i + 2);
        if ($i == "failed") failed = $(i + 2);
    }
    if (mode == "") next;
    n[mode]++;
    t[mode, n[mode]] = tps;
    a[mode, n[mode]] = p50;
    b[mode, n[mode]] = p99;
    c[mode, n[mode]] = p999;
    o[mode, n[mode]] = ok;
    f[mode, n[mode]] = failed;
}
function sortn(arr, key, count,    i, j, v) {
    for (i = 2; i <= count; i++) {
        v = arr[key, i];
        j = i - 1;
        while (j >= 1 && arr[key, j] + 0 > v + 0) {
            arr[key, j + 1] = arr[key, j];
            j--;
        }
        arr[key, j + 1] = v;
    }
}
END {
    for (m in n) {
        count = n[m];
        sortn(t, m, count); sortn(a, m, count); sortn(b, m, count); sortn(c, m, count);
        sortn(o, m, count); sortn(f, m, count);
        mid = int((count + 1) / 2);
        printf "MEDIAN mode=%s runs=%d tps=%s p50_us=%s p99_us=%s p999_us=%s ok=%s failed=%s\n", m, count, t[m, mid], a[m, mid], b[m, mid], c[m, mid], o[m, mid], f[m, mid];
    }
}' "$RESULTS"
