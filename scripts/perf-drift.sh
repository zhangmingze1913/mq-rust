#!/bin/bash
# Measure send throughput repeatedly and separate code effects from host drift.
# Records a fixed CPU calibration loop next to every run so raw TPS can be
# normalised, plus the steal time reported by the kernel.
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
BIN="$ROOT/target/release"
REPS=${1:-6}
PORT=${2:-60400}
CONNS=${CONNS:-48}
COUNT=${COUNT:-200000}
WARMUP=${WARMUP:-20000}
OUT=${OUT:-/tmp/perf-drift.txt}
for bin in mq-namesrv mq-broker mq-loadgen; do
    if [ ! -x "$BIN/$bin" ]; then
        echo "missing $BIN/$bin; run: cargo build --release -p mq-namesrv -p mq-broker -p mq-loadgen" >&2
        exit 1
    fi
done
: >"$OUT"

steal_ticks() {
    awk '/^cpu / {print $9}' /proc/stat
}

calib_ops() {
    "$BIN/mq-loadgen" --mode cpu --calib-ms 300 | sed -n 's/.*ops=\([0-9]*\).*/\1/p'
}

bench_once() {
    local port=$1
    local bp=$((port + 10)) dir ns br hz start end t0 t1 calib
    dir=$(mktemp -d)
    "$BIN/mq-namesrv" --listen "127.0.0.1:${port}" >/tmp/drift-ns.log 2>&1 &
    ns=$!
    "$BIN/mq-broker" --listen "127.0.0.1:${bp}" --namesrv "127.0.0.1:${port}" \
        --advertise-addr "127.0.0.1:${bp}" --store-root "$dir" --queues 4 \
        --metrics-listen "127.0.0.1:$((bp + 1))" --admin-listen "127.0.0.1:$((bp + 2))" \
        --audit-path "$dir/audit.log" --inbox-path "$dir/inbox.log" >/tmp/drift-broker.log 2>&1 &
    br=$!
    for p in "$port" "$bp"; do
        for _ in $(seq 1 150); do
            (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && break
            sleep 0.05
        done
    done
    hz=$(getconf CLK_TCK)
    read -r < <(awk '{print $14 + $15}' "/proc/$br/stat")
    start=$REPLY
    calib=$(calib_ops)
    if [ -z "$calib" ] || [ "$calib" -le 0 ]; then
        calib=1
    fi
    t0=$(date +%s%N)
    local load
    load=$("$BIN/mq-loadgen" --broker "127.0.0.1:${bp}" --topic Drift --count "$COUNT" \
        --connections "$CONNS" --pipeline 64 --size 1024 --queues 4 --warmup "$WARMUP")
    t1=$(date +%s%N)
    read -r < <(awk '{print $14 + $15}' "/proc/$br/stat")
    end=$REPLY
    kill "$br" "$ns" 2>/dev/null
    wait "$br" "$ns" 2>/dev/null
    rm -rf "$dir"
    local tps cpu_ms wall_ms tps_norm cpu_us
    tps=$(echo "$load" | sed -n 's/.* tps=\([0-9]*\).*/\1/p')
    cpu_ms=$(( (end - start) * 1000 / hz ))
    wall_ms=$(( (t1 - t0) / 1000000 ))
    tps_norm=$(( tps * 1000000 / calib ))
    cpu_us=$(( cpu_ms * 1000 / COUNT ))
    echo "tps=$tps calib_ops=$calib tps_per_mops=$tps_norm broker_cpu_ms=$cpu_ms cpu_us_per_msg=$cpu_us wall_ms=$wall_ms loadavg=$(cut -d' ' -f1-3 /proc/loadavg) steal_ticks=$(steal_ticks)"
}

for rep in $(seq 1 "$REPS"); do
    echo "rep=$rep $(bench_once $((PORT + rep * 40)))" | tee -a "$OUT"
done
awk '{for (i = 1; i <= NF; i++) if ($i ~ /^tps=/) {split($i, a, "="); t[NR] = a[2]}}
     END {
         n = 0
         for (k = 1; k <= NR; k++) if (k in t) { n++; sum += t[k]; sq += t[k] * t[k] }
         mean = sum / n
         sd = sqrt(sq / n - mean * mean)
         printf "tps_mean=%.0f tps_sd=%.0f tps_cv=%.1f%%\n", mean, sd, 100 * sd / mean
     }' "$OUT"
