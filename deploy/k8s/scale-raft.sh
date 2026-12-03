#!/bin/sh
# Scale the raft4-multi StatefulSet and register/remove the new voter.
# Requires: kubectl, mq-rust image with bash, manifests in this folder applied.
#
# Usage:
#   sh deploy/k8s/scale-raft.sh add 4       # 3 -> 4
#   sh deploy/k8s/scale-raft.sh remove 3    # 4 -> 3
set -eu

ACTION="${1:-add}"
REPLICAS="${2:-4}"
NS="${NS:-mq-rust}"
STS="${STS:-mq-rust-broker}"
SVC="${SVC:-mq-rust-broker}"

admin_get() {
    pod="$1"
    path="$2"
    kubectl -n "$NS" exec "$pod" -- bash -c \
        "exec 3<>/dev/tcp/127.0.0.1/9091; printf 'GET $path HTTP/1.0\\r\\nHost: x\\r\\n\\r\\n' >&3; cat <&3" 2>/dev/null
}

admin_post() {
    pod="$1"
    path="$2"
    kubectl -n "$NS" exec "$pod" -- bash -c \
        "exec 3<>/dev/tcp/127.0.0.1/9091; printf 'POST $path HTTP/1.0\\r\\nHost: x\\r\\nContent-Length: 0\\r\\nConnection: close\\r\\n\\r\\n' >&3; cat <&3" 2>/dev/null
}

find_leader() {
    i=0
    while [ "$i" -lt "$REPLICAS" ]; do
        pod="$STS-$i"
        body=$(admin_get "$pod" /raft/state || true)
        leader=$(printf '%s' "$body" | sed -n 's/.*"leader":\([0-9][0-9]*\).*/\1/p')
        if [ -n "${leader:-}" ] && [ "$leader" != "null" ]; then
            printf '%s %s\n' "$STS-$((leader - 1))" "$leader"
            return 0
        fi
        i=$((i + 1))
    done
    return 1
}

echo "== scaling $STS to $REPLICAS =="
kubectl -n "$NS" scale statefulset "$STS" --replicas="$REPLICAS"
kubectl -n "$NS" rollout status statefulset "$STS" --timeout=180s

read -r LEADER_POD LEADER_ID <<EOF
$(find_leader)
EOF
if [ -z "${LEADER_POD:-}" ]; then
    echo "no raft leader found" >&2
    exit 1
fi
echo "leader: pod=$LEADER_POD id=$LEADER_ID"

if [ "$ACTION" = "add" ]; then
    NODE="$REPLICAS" # broker ids start at 1; new pod index = replicas-1
    ADDR="$STS-$((NODE - 1)).$SVC:19301"
    echo "== add node $NODE ($ADDR) =="
    admin_post "$LEADER_POD" "/raft/add?node=$NODE&addr=$ADDR"
else
    LAST="$REPLICAS"
    NODE="$((LAST + 1))"
    echo "== remove node $NODE =="
    admin_post "$LEADER_POD" "/raft/remove?node=$NODE"
fi

echo
echo "== final state =="
admin_get "$LEADER_POD" /raft/state
