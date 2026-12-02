#!/bin/sh
# Validate the rendered Kubernetes manifests with kubeconform.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
KUBECONFORM=${KUBECONFORM:-kubeconform}
command -v "$KUBECONFORM" >/dev/null 2>&1 || {
    echo "kubeconform not found; install https://github.com/yannh/kubeconform" >&2
    exit 2
}
FILES="mq-rust.yaml raft3.yaml raft4.yaml raft4-multi.yaml raft3-dynamic.yaml full-link-k3s.yaml"
set -- 
for f in $FILES; do
    set -- "$@" "$ROOT/deploy/k8s/$f"
done
"$KUBECONFORM" -strict -summary "$@"
