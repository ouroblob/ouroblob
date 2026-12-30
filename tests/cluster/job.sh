#!/bin/sh
# Prints a Kubernetes job that runs run.sh in several pods, for `kubectl apply -f -`.
# Usage: job.sh sim|random|consistency IMAGE PODS [VARIABLE=VALUE...]
#
# The variables are those of run.sh. For `consistency`, RELEASE is the Helm release of
# ouroblob (ouroblob) and GATEWAYS the number of its gateways (2): this adds a service that
# has the address of each of them, and takes the keys from the secret of the release.
# CPU and MEMORY are what each pod gets (4 and 8Gi), and ARCH is that of the image (amd64).
set -eu
what=${1:?sim, random or consistency}
image=${2:?the image}
pods=${3:?the number of pods}
shift 3
release=ouroblob gateways=2 arch=amd64 cpu=4 memory=8Gi variables=
for variable in "$@"; do
    value=${variable#*=}
    case $variable in
    RELEASE=*) release=$value ;;
    GATEWAYS=*) gateways=$value ;;
    ARCH=*) arch=$value ;;
    CPU=*) cpu=$value ;;
    MEMORY=*) memory=$value ;;
    *=*) variables="$variables
            - {name: ${variable%%=*}, value: \"$value\"}" ;;
    *) echo "$0: no variable: $variable" >&2 && exit 2 ;;
    esac
done
name=ouroblob-test-$what

if [ "$what" = consistency ]; then
    # As the chart names it
    case $release in *ouroblob*) part=$release-gateway ;; *) part=$release-ouroblob-gateway ;; esac
    variables="$variables
            - {name: OUROBLOB_ENDPOINTS, value: \"$name:9000\"}
            - {name: OUROBLOB_GATEWAYS, value: \"$gateways\"}
            - name: AWS_ACCESS_KEY_ID
              valueFrom: {secretKeyRef: {name: $part, key: access-key}}
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom: {secretKeyRef: {name: $part, key: secret-key}}"
    cat <<YAML
apiVersion: v1
kind: Service
metadata:
  name: $name
spec:
  clusterIP: None
  selector:
    app.kubernetes.io/name: ouroblob
    app.kubernetes.io/instance: $release
    app.kubernetes.io/component: gateway
  ports:
    - {name: s3, port: 9000}
---
YAML
fi
cat <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: $name
spec:
  completionMode: Indexed
  completions: $pods
  parallelism: $pods
  # A pod that fails has found something: it isn't started again, and the others go on
  backoffLimitPerIndex: 0
  maxFailedIndexes: $pods
  template:
    metadata:
      labels: {app: $name}
      # Karpenter would move it to another machine, and it would start again
      annotations: {karpenter.sh/do-not-disrupt: "true"}
    spec:
      restartPolicy: Never
      nodeSelector: {kubernetes.io/arch: $arch}
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 65532, fsGroup: 65532}
      containers:
        - name: tests
          image: $image
          args: [$what]
          env:
            - {name: RUST_BACKTRACE, value: "1"}$variables
          resources:
            requests: {cpu: $cpu, memory: $memory}
            limits: {cpu: $cpu, memory: $memory}
          volumeMounts:
            - {name: disk, mountPath: /src/target/tmp}
            - {name: disk, mountPath: /tmp}
      volumes:
        - name: disk
          emptyDir: {}
YAML
