#!/usr/bin/env bash
# Writes manifests that need nothing but `kubectl apply`: a.yaml with the disks of the
# machines, b.yaml the same with a sync before each answer, c.yaml with volumes of EBS, and
# bench.yaml with what measures them.
# Usage: render.sh DIRECTORY NAMESPACE TAG
set -euo pipefail
cd "$(dirname "$0")"
dir=$1 namespace=$2 tag=$3
mkdir -p "$dir"
random() { od -An -N "$1" -tx1 /dev/urandom | tr -d ' \n'; }
access_key=perf$(random 8) secret_key=$(random 20) cluster_secret=$(random 24)
# Objects say their namespace, so that they can't get into another one
in_namespace() { sed "s/^metadata:\$/metadata:\n  namespace: $namespace/"; }
render() {
    helm template ouroblob-perf ../../../charts/ouroblob --namespace "$namespace" --values values.yaml \
        --set "image.tag=$tag,gateway.accessKey=$access_key,gateway.secretKey=$secret_key,cluster.secret=$cluster_secret" "$@" |
        in_namespace
}
render > "$dir/a.yaml"
render --set node.sync=true > "$dir/b.yaml"
render --values values-gp3.yaml > "$dir/c.yaml"
{ cat warp.yaml; echo ---; cat fio.yaml; } | in_namespace > "$dir/bench.yaml"
chmod 600 "$dir"/*.yaml
