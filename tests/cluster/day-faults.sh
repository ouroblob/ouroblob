#!/bin/sh
# Disturbs a cluster for a day while clients use it, and says at the end whether everything was
# right. It runs in a pod of the same namespace: day.sh next to it makes all that it needs.
#
# RELEASE      the Helm release of ouroblob. RELEASE-load and RELEASE-consistency are the jobs
#              of the clients
# IMAGE        the image of the tests, for the pods that disturb disks
# TIME         for how many seconds
# PAUSE        how many seconds are between two faults, about (300)
# LONGEST      the most seconds that a disk is slow or full, or a node is drained (1200)
# RECOVER      in how many seconds everything has to run again after a fault (1800)
# SETTLE       in how many seconds after the last fault the compactor has to find all copies
#              (14400). It looks every hour. 0 doesn't wait for it
# CHECK        in how many seconds the clients have to check everything at the end (14400)
# TELL         how many seconds are between two lines of state (3600)
# ZONES        how many zones there seem to be (0). New pods wait until they get theirs here
# UPGRADE      the image of ouroblob to go to after half of the time. Without one, all pods are
#              only started again, one after the other
# CHARTS       a folder with step1.yaml and step2.yaml, to apply one after the other instead
set -u
release=${RELEASE:?} image=${IMAGE:?} time=${TIME:?}
pause=${PAUSE:-300} longest=${LONGEST:-1200} recover=${RECOVER:-1800} settle=${SETTLE:-14400}
check=${CHECK:-14400} tell=${TELL:-3600} upgrade=${UPGRADE:-} zones=${ZONES:-0} charts=${CHARTS:-}
namespace=${NAMESPACE:-$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)}
nodes=statefulset/$release-node
helper=$release-disk
work=$(mktemp -d)
# Where kubectl keeps what it has found out
export HOME="$work"
touch "$work/bad" "$work/ends" "$work/faults"
start=$(date +%s)
next_state=$((start + tell))

say() { echo "$(date -u +%FT%TZ) $*"; }

# Notes a reason to fail, once
bad() {
    grep -qxF "$*" "$work/bad" && return
    echo "$*" >> "$work/bad"
    say "WRONG: $*"
}

k() { kubectl --request-timeout=60s "$@"; }

# The same, but it tries again: the API server may be away for a moment as well
try() {
    for _ in 1 2 3 4 5; do
        k "$@" && return
        sleep 5
    done
    return 1
}

random() { shuf -i "$1-$2" -n 1; }

pods() {
    try get pod -o name -l "app.kubernetes.io/instance=$release${1:+,app.kubernetes.io/component=$1}" | sed 's#^pod/##'
}

metrics() { k get --raw "/api/v1/namespaces/$namespace/pods/$1:$2/proxy/metrics" 2> /dev/null; }

# Looks for programs that have ended by themselves. A pod that was killed here is a new one
look_for_ends() {
    local pod uid count code reason
    k get pod -l "app.kubernetes.io/instance=$release" -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.uid}{" "}{.status.containerStatuses[0].restartCount}{" "}{.status.containerStatuses[0].lastState.terminated.exitCode}{" "}{.status.containerStatuses[0].lastState.terminated.reason}{"\n"}{end}' > "$work/now" || return 0
    while read -r pod uid count code reason; do
        [ "${count:-0}" -gt 0 ] 2> /dev/null || continue
        grep -qxF "$uid $count" "$work/ends" && continue
        echo "$uid $count" >> "$work/ends"
        case "$code $reason" in
        *OOMKilled*) bad "$pod had too little memory" ;;
        101* | 13[24569]*) bad "$pod has crashed with exit code $code: $(k logs "$pod" --previous --tail=3 | tr '\n' ' ')" ;;
        *) say "$pod has ended with exit code ${code:-?}, and runs again" ;;
        esac
    done < "$work/now"
}

# Says how everything is, in one line
state() {
    local line pod port load rounds
    line=
    for pod in $(pods); do
        port=7002
        case $pod in "$release"-oxia-*) port=8080 ;; esac
        metrics "$pod" "$port" > "$work/page"
        line="$line, ${pod#"$release"-} $(awk '
            $1 == "process_resident_memory_bytes" { memory = int($2 / 1048576) }
            $1 == "process_open_fds" { files = int($2) }
            $1 == "ouroblob_chunks_short" { short = $2 }
            $1 == "ouroblob_chunks_not_repaired" { failed = $2 }
            $1 == "ouroblob_copies_checked_age_seconds" { age = int($2 / 60) }
            END {
                printf "%s MiB %s files", memory == "" ? "?" : memory, files == "" ? "?" : files
                if (age != "") printf " (%d chunks with too few copies, %d not repaired, %d minutes ago)", short, failed, age
            }' "$work/page")"
    done
    load=$(k logs "job/$release-load" --tail=20 2> /dev/null | sed -n 's/^\(state\|result\): //p' | tail -n 1)
    rounds=$(k logs "job/$release-consistency" --tail=1 2> /dev/null)
    say "state: after $((($(date +%s) - start) / 60)) minutes, $(wc -l < "$work/faults") faults, $(wc -l < "$work/bad") problems. Objects: ${load:-?}. Consistency: ${rounds:-?}. Memory and open files: ${line#, }"
}

# Waits, and has an eye on everything meanwhile
rest() {
    local until left
    until=$(($(date +%s) + $1))
    while :; do
        look_for_ends
        if [ "$(date +%s)" -ge "$next_state" ]; then
            state
            next_state=$((next_state + tell))
        fi
        left=$((until - $(date +%s)))
        [ "$left" -gt 0 ] || return 0
        sleep $((left < 15 ? left : 15))
    done
}

# Gives a zone to each pod that waits for one, and so lets it start. The disks of a node are in a
# zone, so it always gets the same, and waits while that is lost. The others can be anywhere.
give_zones() {
    local lost pod part gate zone fewest count other
    k get pod -l "app.kubernetes.io/instance=$release" -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.labels.app\.kubernetes\.io/component}{" "}{.spec.schedulingGates[*].name}{"\n"}{end}' > "$work/waiting" 2> /dev/null || return 0
    lost=$(cat "$work/lost" 2> /dev/null)
    while read -r pod part gate; do
        [ -n "$gate" ] || continue
        if [ "$part" = node ]; then
            zone=$((${pod##*-} % zones))
            [ "$zone" != "$lost" ] || continue
        else
            fewest= zone=
            for other in $(seq 0 $((zones - 1))); do
                [ "$other" != "$lost" ] || continue
                count=$(k get pod -o name -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=$part,ouroblob-day/zone=zone-$other" | wc -l)
                if [ -z "$fewest" ] || [ "$count" -lt "$fewest" ]; then
                    fewest=$count zone=$other
                fi
            done
        fi
        k patch pod "$pod" --type=json -p "[
            {\"op\": \"add\", \"path\": \"/metadata/labels/ouroblob-day~1zone\", \"value\": \"zone-$zone\"},
            {\"op\": \"remove\", \"path\": \"/spec/schedulingGates\"}]" > /dev/null 2>&1
    done < "$work/waiting"
}

wait_until_ready() {
    local part end
    # Until Kubernetes knows that something is missing
    sleep "${NOTICE:-5}"
    for part in "$nodes" "deployment/$release-gateway" "deployment/$release-compactor" "statefulset/$release-oxia"; do
        end=$(($(date +%s) + recover))
        # It ends early if the API server is away
        until kubectl rollout status "$part" --timeout=60s > "$work/rollout" 2>&1; do
            if [ "$(date +%s)" -ge "$end" ]; then
                bad "$part doesn't run again $recover s after: $1: $(tail -n 1 "$work/rollout")"
                break
            fi
            sleep 1
            rest 0
        done
    done
}

# Runs a pod next to a node, with the same disk. It doesn't need any right on the machine
disturb_disk() {
    local how pod seconds end phase
    how=$1 pod=$2 seconds=$3
    try delete pod "$helper" --ignore-not-found --wait > /dev/null
    cat > "$work/disk.yaml" << YAML
apiVersion: v1
kind: Pod
metadata:
  name: $helper
  labels: {app.kubernetes.io/part-of: ouroblob-day}
  annotations: {karpenter.sh/do-not-disrupt: "true"}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 60
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    runAsGroup: 65532
    fsGroup: 65532
    fsGroupChangePolicy: OnRootMismatch
    seccompProfile: {type: RuntimeDefault}
  # Only one machine can use the volume
  affinity:
    podAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels: {statefulset.kubernetes.io/pod-name: $pod}
  containers:
    - name: disk
      image: $image
      args: [day-disk, $how, "$seconds"]
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      resources:
        requests: {cpu: 50m, memory: 64Mi}
      volumeMounts:
        - {name: disk, mountPath: /disk}
  volumes:
    - name: disk
      persistentVolumeClaim: {claimName: disk0-$pod}
YAML
    try apply -f "$work/disk.yaml" > /dev/null || return
    end=$(($(date +%s) + seconds + 600))
    phase=
    while [ "$(date +%s)" -lt "$end" ]; do
        phase=$(k get pod "$helper" -o 'jsonpath={.status.phase}')
        case $phase in Succeeded | Failed) break ;; esac
        rest 5
    done
    say "the disk: ${phase:-?}: $(k logs "$helper" --tail=2 2> /dev/null | tr '\n' ' ')"
    try delete pod "$helper" --ignore-not-found --wait > /dev/null
    [ "$phase" = Succeeded ]
}

ouroblob() {
    local pod
    pod=$1
    shift
    k exec "$pod" -c node -- /usr/local/bin/ouroblob "$@"
}

# Puts a drained node back to use, whatever it takes
undrain() {
    local node end
    [ -e "$work/drained" ] || return 0
    node=$(cat "$work/drained")
    end=$(($(date +%s) + recover))
    # Any node can ask for it
    until ouroblob "$(pods node | shuf -n 1)" undrain /etc/ouroblob/node.toml node "$node"; do
        if [ "$(date +%s)" -ge "$end" ]; then
            bad "node $node can't be used again after it was drained"
            return
        fi
        sleep 5
    done
    rm "$work/drained"
}

kill_pod() {
    local pod
    pod=$(pods "$1" | shuf -n 1)
    [ -n "$pod" ] || return
    shift
    say "fault: $pod ends${1:+ at once}"
    k delete pod "$pod" --wait=false "$@" > /dev/null 2>&1
}

fault() {
    local what pod node zone seconds
    what=$1
    case $what in
    kill-*) kill_pod "${what#kill-}" --force --grace-period=0 ;;
    stop-*) kill_pod "${what#stop-}" ;;
    slow-disk | full-disk)
        pod=$(pods node | shuf -n 1)
        k get pvc "disk0-$pod" > /dev/null 2>&1 || return
        seconds=$(random $((longest / 10 + 1)) "$longest")
        say "fault: the disk of $pod is ${what%-disk} for $seconds s"
        disturb_disk "${what%-disk}" "$pod" "$seconds" || disturb_disk clean "$pod" 0 ||
            bad "the disk of $pod could not be cleaned up"
        ;;
    lose-zone)
        zone=$(random 0 $((zones - 1)))
        seconds=$(random $((longest / 4 + 1)) "$longest")
        echo "$zone" > "$work/lost"
        say "fault: zone-$zone is lost for $seconds s, with $(k get pod -o name -l "ouroblob-day/zone=zone-$zone" | sed "s#^pod/$release-##" | paste -sd ' ')"
        k delete pod -l "app.kubernetes.io/instance=$release,ouroblob-day/zone=zone-$zone" --force --grace-period=0 --wait=false > /dev/null 2>&1
        rest "$seconds"
        rm "$work/lost"
        say "zone-$zone is back"
        ;;
    drain)
        pod=$(pods node | shuf -n 1)
        # The ids begin with 1
        node=$((${pod##*-} + 1))
        if ! ouroblob "$pod" --help 2> /dev/null | grep -q ' undrain '; then
            say "this version can't drain a node"
            return
        fi
        seconds=$(random $((longest / 2)) "$longest")
        say "fault: node $node is drained for $seconds s"
        echo "$node" > "$work/drained"
        ouroblob "$pod" drain /etc/ouroblob/node.toml node "$node" || say "it could not be drained"
        rest "$seconds"
        undrain
        ;;
    esac
    echo "$what" >> "$work/faults"
    # Sometimes a gateway has to find out while it starts
    if [ "$(random 1 4)" = 1 ]; then kill_pod gateway --force --grace-period=0; fi
    wait_until_ready "$what"
}

add_node() {
    local count
    count=$(($(try get "$nodes" -o 'jsonpath={.spec.replicas}') + 1))
    say "change: now there are $count nodes"
    try scale "$nodes" --replicas="$count" > /dev/null || bad "no node could be added"
    wait_until_ready "a new node"
}

change() {
    if [ -n "$charts" ]; then change_chart; else change_image; fi
}

change_image() {
    local part
    say "change: all pods get ${upgrade:-the same image again}"
    for part in "$nodes" "deployment/$release-gateway" "deployment/$release-compactor"; do
        if [ -n "$upgrade" ]; then
            try set image "$part" "*=$upgrade" > /dev/null || bad "$part didn't get the new image"
        else
            try rollout restart "$part" > /dev/null || bad "$part could not be started again"
        fi
        wait_until_ready "the upgrade of $part"
    done
}

# Goes from the version that it began with to the new chart, as skills/upgrading says
change_chart() {
    local step
    for step in 1 2; do
        say "change: step $step of the upgrade to another chart"
        try apply -f "$charts/step$step.yaml" > "$work/applied" 2>&1 ||
            bad "step $step of the upgrade can't be applied: $(tail -n 3 "$work/applied" | tr '\n' ' ')"
        wait_until_ready "step $step of the upgrade"
    done
    if k exec "deployment/$release-compactor" -- ouroblob finish-upgrade /etc/ouroblob/compactor.toml > "$work/finished" 2>&1; then
        say "change: $(tail -n 1 "$work/finished")"
    else
        bad "the upgrade can't be finished: $(tail -n 3 "$work/finished" | tr '\n' ' ')"
    fi
}

# Waits until the compactor has looked at everything after the last fault, and found all copies
wait_for_copies() {
    local calm end found pod numbers
    calm=$(date +%s)
    end=$((calm + settle))
    found="it hasn't looked at them"
    while [ "$(date +%s)" -lt "$end" ]; do
        for pod in $(pods compactor); do
            metrics "$pod" 7002 > "$work/page"
            numbers=$(awk -v calm="$(($(date +%s) - calm))" '
                $1 == "ouroblob_chunks_short" { short = $2 }
                $1 == "ouroblob_chunks_not_repaired" { failed = $2 }
                $1 == "ouroblob_copies_checked_age_seconds" { age = $2 }
                END { if (age != "" && age < calm) printf "%d %d", short, failed }' "$work/page")
            [ "$numbers" != "0 0" ] || return 0
            [ -z "$numbers" ] || found="${numbers% *} chunks have too few copies, and ${numbers#* } can't be repaired"
        done
        rest 60
    done
    bad "the compactor doesn't find all copies $settle s after the last fault: $found"
}

# Waits for a job of clients, and looks at its result
wait_for_clients() {
    local job end done result
    job=$1
    end=$(($(date +%s) + check))
    while :; do
        # How many pods have ended well, and how many not
        done=$(k get "job/$job" -o 'jsonpath={.status.succeeded},{.status.failed}')
        case $done in *[1-9]*) break ;; esac
        [ "$(date +%s)" -lt "$end" ] || break
        rest 15
    done
    result=$(try logs "job/$job" --tail=20 | grep '^result: ' | tail -n 1)
    say "$job: ${result:-no result}"
    case $result in
    "result: ok"*) ;;
    *) bad "$job: ${result:-no result}" ;;
    esac
}

# Also if somebody stops this pod
trap 'undrain; kill $giver 2> /dev/null; k delete pod "$helper" --ignore-not-found --wait=false; exit 1' TERM INT

giver=
if [ "$zones" -gt 0 ]; then
    # All the time, as every fault makes new pods
    while :; do
        give_zones
        sleep 2
    done &
    giver=$!
fi

say "waits until everything runs"
wait_until_ready "the start"
end=$(($(date +%s) + time))
adds_at=$((end - time * 3 / 4))
changes_at=$((end - time / 2))
while :; do
    now=$(date +%s)
    [ "$now" -lt "$end" ] || break
    if [ "$adds_at" -gt 0 ] && [ "$now" -ge "$adds_at" ]; then
        add_node
        adds_at=0
    elif [ "$changes_at" -gt 0 ] && [ "$now" -ge "$changes_at" ]; then
        change
        changes_at=0
    else
        fault "$(grep . << KINDS | shuf -n 1
kill-node
kill-node
kill-node
stop-node
kill-gateway
stop-gateway
kill-compactor
kill-compactor
kill-oxia
stop-oxia
slow-disk
full-disk
drain
$([ "$zones" = 0 ] || printf 'lose-zone\nlose-zone')
KINDS
        )"
    fi
    rest "$(random $((pause / 2)) $((pause * 3 / 2)))"
done
# Whatever was missed as a fault took too long
[ "$adds_at" = 0 ] || add_node
[ "$changes_at" = 0 ] || change

say "no more faults: $(sort "$work/faults" | uniq -c | awk '{ printf "%s%d %s", (NR > 1 ? ", " : ""), $1, $2 }')"
undrain
wait_until_ready "the last fault"
[ "$settle" = 0 ] || wait_for_copies
wait_for_clients "$release-load"
wait_for_clients "$release-consistency"
look_for_ends
state
[ -z "$giver" ] || kill "$giver"

took="$(wc -l < "$work/faults") faults in $((($(date +%s) - start) / 60)) minutes"
if [ -s "$work/bad" ]; then
    echo "result: FAILED. $took. $(wc -l < "$work/bad") problems:"
    sed 's/^/  - /' "$work/bad"
    exit 1
fi
echo "result: OK. $took, and every object was right"
