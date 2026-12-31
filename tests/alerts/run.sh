#!/bin/sh
# Checks the alerts of the Helm chart, and that each fires when it has to and not before: see
# test.yaml. It needs Helm, and promtool or Docker. `just chart` runs it.
set -eu
cd "$(dirname "$0")"
dir=$(mktemp -d)
trap 'rm -r "$dir"' EXIT
cp test.yaml "$dir"
# Only the part that Prometheus knows
helm template ouroblob ../../charts/ouroblob --namespace cold --show-only templates/alerts.yaml \
    --set metrics.prometheusRule.enabled=true | sed -n '/^  groups:/,$p' | sed 's/^  //' > "$dir/rules.yaml"
if command -v promtool > /dev/null; then
    promtool check rules "$dir/rules.yaml"
    promtool test rules "$dir/test.yaml"
elif command -v docker > /dev/null; then
    chmod -R a+rX "$dir"
    docker run --rm --volume "$dir:/rules:ro" --entrypoint /bin/sh prom/prometheus:v3.12.0 -c \
        "promtool check rules /rules/rules.yaml && promtool test rules /rules/test.yaml"
else
    echo "skipped: no promtool and no docker"
    exit
fi
# Each alert has a case in which it fires, and one in which it doesn't
for alert in $(sed -n 's/.*- alert: //p' "$dir/rules.yaml"); do
    if ! grep "$alert[,\"]" test.yaml | grep -q ': \[\]' || [ "$(grep -c "$alert" test.yaml)" -lt 2 ]; then
        echo "test.yaml needs a case in which $alert fires, and one in which it doesn't" >&2
        exit 1
    fi
done
