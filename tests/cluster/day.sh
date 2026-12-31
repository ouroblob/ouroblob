#!/bin/sh
# Prints all that a day under load and faults needs, for `kubectl apply -n NAMESPACE -f -`:
# a cluster of its own, clients that know what must be there, and a pod that disturbs it. The
# last line of the log of the job `ouroblob-day` says OK or FAILED. It needs Helm, but only here.
# Usage: day.sh NAMESPACE IMAGE TESTS_IMAGE [VARIABLE=VALUE...]
#
# IMAGE is that of ouroblob and TESTS_IMAGE that of the Dockerfile next to this, both with a tag.
# HOURS       how long there are faults (26). Data must be a day old before the compactor frees
#             its space, so a shorter one doesn't see that. MINUTES is the same for a try
# UPGRADE     the image to go to after half of the time. Without one, all pods start again
# FROM_CHART, FROM_IMAGE   the chart and the image of an older version to begin with, such as
#             0.1.0. After half of the time, the chart of this folder and IMAGE take their place
# TLS         `true` encrypts all connections between the parts, and those of the clients. It needs
#             openssl, but only here
# NODES, GATEWAYS   how many there are (4 and 3, or 6 with ZONES). Later there is one more node
# ZONES       in how many zones they seem to be, such as 3, although the machines may all be in
#             one. Sometimes one of them is lost for a while. Without it, there are none
# STORAGE_CLASS     that of all volumes, instead of the default
# DISK_SIZE   of each node (150Gi)
# ARCH        of the machines (amd64)
# DAY_*       for the clients, such as DAY_KIB_PER_SECOND=1024: see skills/testing/SKILL.md
# Others, such as PAUSE, are those of day-faults.sh.
set -eu
namespace=${1:?the namespace}
image=${2:?the image of ouroblob}
tests=${3:?the image of the tests}
shift 3
here=$PWD
cd "$(dirname "$0")"
release=ouroblob-day
seconds=$((26 * 3600)) nodes= zones=0 gateways=3 arch=amd64 class= size= faults= clients=
tls= from= from_image= upgrade=
for variable in "$@"; do
    value=${variable#*=}
    case $variable in
    HOURS=*) seconds=$((value * 3600)) ;;
    MINUTES=*) seconds=$((value * 60)) ;;
    NODES=*) nodes=$value ;;
    GATEWAYS=*) gateways=$value ;;
    ZONES=*) zones=$value ;;
    TLS=*) [ "$value" != true ] || tls=true ;;
    FROM_CHART=*) if [ -e "$here/$value" ]; then from=$here/$value; else from=$value; fi ;;
    FROM_IMAGE=*) from_image=$value ;;
    STORAGE_CLASS=*) class=$value ;;
    DISK_SIZE=*) size=$value ;;
    ARCH=*) arch=$value ;;
    DAY_*=*) clients="$clients
            - {name: OUROBLOB_${variable%%=*}, value: \"$value\"}" ;;
    UPGRADE=* | PAUSE=* | LONGEST=* | RECOVER=* | SETTLE=* | CHECK=* | TELL=*)
        faults="$faults
            - {name: ${variable%%=*}, value: \"$value\"}"
        [ "${variable%%=*}" != UPGRADE ] || upgrade=true
        ;;
    *) echo "$0: no variable: $variable" >&2 && exit 2 ;;
    esac
done
for one in "$image" "${from_image:-a:b}"; do
    case ${one##*/} in *:*) ;; *) echo "$0: $one has no tag" >&2 && exit 2 ;; esac
done
if [ -n "$from$from_image" ]; then
    [ -n "$from" ] && [ -n "$from_image" ] || { echo "$0: FROM_CHART and FROM_IMAGE need each other" >&2 && exit 2; }
    # Without a stop, no cluster can begin to encrypt
    [ -z "$tls$upgrade" ] || { echo "$0: FROM_CHART goes with neither TLS nor UPGRADE" >&2 && exit 2; }
fi
[ "$zones" != 1 ] || { echo "$0: one zone is none" >&2 && exit 2; }
# Two in each zone, as groups need
nodes=${nodes:-$((zones > 0 ? 6 : 4))}

# Has all pods but that of Oxia wait until day-faults.sh gives them a zone, as a label that is not
# that of real zones
in_zones() {
    [ "$zones" -gt 0 ] || { cat && return; }
    awk '
        /^---/ { part = "" }
        /^    app.kubernetes.io\/component: / { part = $2 }
        /^      containers:/ && part ~ /^(node|gateway|compactor)$/ {
            print "      schedulingGates: [{name: ouroblob-day/zone}]"
        }
        { sub(/labels\[.topology.kubernetes.io\/zone.\]/, "labels[\x27ouroblob-day/zone\x27]"); print }'
}

# Prints what a chart makes. Usage: render CHART IMAGE NODES [ARGUMENT...]
render() {
    chart=$1 of=$2 count=$3
    shift 3
    helm template "$release" "$chart" --namespace "$namespace" --values day-values.yaml \
        --set image.repository="${of%:*}" --set-string image.tag="${of##*:}" \
        --set node.replicas="$count" --set gateway.replicas="$gateways" \
        --set node.storageClass="$class" --set oxia.storageClass="$class" ${size:+--set node.diskSize="$size"} \
        --set-string "node.nodeSelector.kubernetes\.io/arch=$arch" \
        --set-string "gateway.nodeSelector.kubernetes\.io/arch=$arch" \
        --set-string "compactor.nodeSelector.kubernetes\.io/arch=$arch" \
        --set-string "oxia.nodeSelector.kubernetes\.io/arch=$arch" "$@" > "$work/rendered"
    in_zones < "$work/rendered"
}

random() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }

indented() { sed 's/^/    /' "$1"; }

work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
if [ -n "$from" ]; then
    # The keys of the clients stay the same
    keys="gateway.accessKey=$(random),gateway.secretKey=$(random)"
    render "$from" "$from_image" "$nodes" --set-string "$keys"
    keys=$keys,cluster.secret=$(random)
    # There is one more node by then. The two steps are those of skills/upgrading
    render ../../charts/ouroblob "$image" $((nodes + 1)) --set-string "$keys" \
        --set cluster.insecureInternal=true > "$work/step1"
    render ../../charts/ouroblob "$image" $((nodes + 1)) --set-string "$keys" > "$work/step2"
elif [ -n "$tls" ]; then
    render ../../charts/ouroblob "$image" "$nodes" \
        --set cluster.tlsSecret="$release-tls" --set gateway.tlsSecret="$release-tls"
else
    render ../../charts/ouroblob "$image" "$nodes"
fi

labels='{app.kubernetes.io/part-of: ouroblob-day, sidecar.istio.io/inject: "false"}'

# Prints a job of one pod. Usage: job NAME WHAT CPU MEMORY ACCOUNT VARIABLES [CONFIG_MAP]
# The files of the config map are in /charts
job() {
    cat << YAML
---
apiVersion: batch/v1
kind: Job
metadata:
  name: $1
  labels: $labels
spec:
  # A second one would not know what the first one did
  backoffLimit: 0
  template:
    metadata:
      labels: $labels
      annotations: {karpenter.sh/do-not-disrupt: "true"}
    spec:
      restartPolicy: Never
      nodeSelector: {kubernetes.io/arch: $arch}
      $5
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: tests
          image: $tests
          args: [$2]
          env:
            - {name: RUST_BACKTRACE, value: "1"}$6
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
          resources:
            requests: {cpu: $3, memory: $4}
            limits: {memory: $4}
          volumeMounts:
            - {name: tmp, mountPath: /tmp}
            ${7:+- {name: charts, mountPath: /charts\}}
      volumes:
        - name: tmp
          emptyDir: {}
        ${7:+- {name: charts, configMap: {name: $7\}\}}
YAML
}

access="
            - {name: OUROBLOB_ENDPOINTS, value: \"http${tls:+s}://$release-each-gateway:9000\"}
            - {name: OUROBLOB_GATEWAYS, value: \"$gateways\"}
            - name: AWS_ACCESS_KEY_ID
              valueFrom: {secretKeyRef: {name: $release-gateway, key: access-key}}
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom: {secretKeyRef: {name: $release-gateway, key: secret-key}}"
if [ -n "$tls" ]; then
    access="$access
            - name: OUROBLOB_CA
              valueFrom: {secretKeyRef: {name: $release-tls, key: ca.crt}}"
fi
# 0.1.0 refuses tags, and rules for a bucket
[ -z "$from" ] || access="$access
            - {name: OUROBLOB_TAGS, value: \"0\"}"
job "$release-load" day '"2"' 2Gi 'automountServiceAccountToken: false' "$access
            - {name: OUROBLOB_DAY_SECONDS, value: \"$seconds\"}$clients"
# Few at a time, as nobody deletes for good what it writes before a day is over
job "$release-consistency" consistency '"1"' 2Gi 'automountServiceAccountToken: false' "$access
            - {name: OUROBLOB_CONSISTENCY_SECONDS, value: \"$seconds\"}
            - {name: OUROBLOB_CONSISTENCY_REST_SECONDS, value: \"$((seconds < 6000 ? seconds / 10 : 600))\"}
            - {name: OUROBLOB_CONSISTENCY_PATIENCE, value: \"3600\"}"
job "$release" day-faults 100m 256Mi "serviceAccountName: $release" "
            - {name: RELEASE, value: \"$release\"}
            - {name: IMAGE, value: \"$tests\"}
            - {name: ZONES, value: \"$zones\"}
            - {name: TIME, value: \"$seconds\"}${from:+
            - {name: CHARTS, value: /charts\}}$faults" "${from:+$release-charts}"
cat << YAML
---
# With the address of each gateway
apiVersion: v1
kind: Service
metadata:
  name: $release-each-gateway
  labels: $labels
spec:
  clusterIP: None
  selector:
    app.kubernetes.io/name: ouroblob
    app.kubernetes.io/instance: $release
    app.kubernetes.io/component: gateway
  ports:
    - {name: s3, port: 9000}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: $release
  labels: $labels
---
# Only in this namespace
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: $release
  labels: $labels
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [get, list, watch, create, patch, delete]
  - apiGroups: [""]
    resources: [pods/log, pods/proxy, persistentvolumeclaims]
    verbs: [get]
  - apiGroups: [""]
    resources: [pods/exec]
    verbs: [get, create]
  - apiGroups: [apps]
    resources: [statefulsets, deployments]
    verbs: [get, list, watch, patch]
  - apiGroups: [apps]
    resources: [statefulsets/scale]
    verbs: [get, patch, update]
  - apiGroups: [batch]
    resources: [jobs]
    verbs: [get, list, watch]
$(if [ -n "$from" ]; then cat << 'RULES'
  # To apply another chart
  - apiGroups: [""]
    resources: [configmaps, secrets, services]
    verbs: [get, create, patch]
  - apiGroups: [apps]
    resources: [statefulsets, deployments]
    verbs: [create]
  - apiGroups: [policy]
    resources: [poddisruptionbudgets]
    verbs: [get, create, patch]
  - apiGroups: [networking.k8s.io]
    resources: [networkpolicies]
    verbs: [get, create, patch]
RULES
fi)
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: $release
  labels: $labels
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: $release}
subjects:
  - {kind: ServiceAccount, name: $release, namespace: $namespace}
YAML

if [ -n "$tls" ]; then
    # One certificate for all: the names of the nodes, and the one that the clients use for each
    # gateway
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 -subj /CN=ouroblob-day-ca \
        -keyout "$work/ca.key" -out "$work/ca.crt" 2> /dev/null
    openssl req -x509 -CA "$work/ca.crt" -CAkey "$work/ca.key" -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
        -nodes -days 30 -subj /CN=ouroblob-day -addext basicConstraints=critical,CA:FALSE \
        -addext extendedKeyUsage=serverAuth,clientAuth \
        -addext "subjectAltName=DNS:*.$release-node.$namespace.svc,DNS:$release-each-gateway" \
        -keyout "$work/tls.key" -out "$work/tls.crt" 2> /dev/null
    cat << YAML
---
apiVersion: v1
kind: Secret
metadata:
  name: $release-tls
  labels: $labels
stringData:
  ca.crt: |
$(indented "$work/ca.crt")
  tls.crt: |
$(indented "$work/tls.crt")
  tls.key: |
$(indented "$work/tls.key")
YAML
fi
if [ -n "$from" ]; then
    cat << YAML
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: $release-charts
  labels: $labels
data:
  step1.yaml: |
$(indented "$work/step1")
  step2.yaml: |
$(indented "$work/step2")
YAML
fi
