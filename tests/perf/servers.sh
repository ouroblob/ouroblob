# The servers that run.sh can measure. It has `work`, a directory, and `root`, that of the
# repository.

# Checks that everything is said about a server that runs already, and that the bucket is
# empty or not there: `warp` deletes all that is in it, before and after each workload.
check_endpoint() {
    : "${PERF_ENDPOINT:?is missing}" "${PERF_REGION:?is missing}" "${PERF_BUCKET:?is missing}"
    : "${PERF_ACCESS_KEY:?is missing}" "${PERF_SECRET_KEY:?is missing}"
    export PERF_ENDPOINT PERF_REGION PERF_BUCKET PERF_ACCESS_KEY PERF_SECRET_KEY PERF_SESSION_TOKEN
    local token=() found
    [ -z "${PERF_SESSION_TOKEN:-}" ] || token=(--config <(echo "header = \"x-amz-security-token: $PERF_SESSION_TOKEN\""))
    # The keys go through a pipe, not an argument
    found=$(curl --silent --show-error --aws-sigv4 "aws:amz:$PERF_REGION:s3" "${token[@]}" \
        --config <(echo "user = \"$PERF_ACCESS_KEY:$PERF_SECRET_KEY\"") \
        "$PERF_ENDPOINT/$PERF_BUCKET?list-type=2&max-keys=1")
    case $found in
        *'<Contents>'*) echo "the bucket $PERF_BUCKET isn't empty, and would be" >&2 && return 1 ;;
        *'<ListBucketResult'* | *'<Code>NoSuchBucket<'*) ;;
        *) echo "can't list the bucket $PERF_BUCKET: $found" >&2 && return 1 ;;
    esac
}

# These protect nothing: the servers are gone after the test, and only listen to this
# machine
use_local_server() {
    export PERF_ENDPOINT=http://$1 PERF_REGION=us-east-1 PERF_BUCKET=ouroblob-perf
    export PERF_ACCESS_KEY=ouroblob-perf PERF_SECRET_KEY=ouroblob-perf-secret
}

# Prints a port that nobody listens on, below those that the system gives to clients
free_port() {
    local port
    while port=$((RANDOM % 5000 + 10000)); do
        (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null || break
    done
    echo "$port"
}

# Waits until a command works
wait_until() {
    local tries
    for tries in $(seq 300); do
        if "$@" > /dev/null 2>&1; then return; fi
        sleep 0.1
    done
    echo "this didn't work in 30 seconds: $*" >&2
    tail -n 5 "$work"/data/*.log >&2 || true
    return 1
}

build_server() {
    case $1 in
        cluster) cargo build --release --package ouroblob-cli ;;
        rustfs) docker pull --quiet "$RUSTFS" > /dev/null ;;
        disk) command -v fio jq > /dev/null || { echo "the disk needs fio and jq" >&2 && return 2; } ;;
        *) echo "there is no such target: $1" >&2 && return 2 ;;
    esac
}

start_server() {
    rm -rf "$work/data"
    mkdir "$work/data"
    "start_$1"
}

stop_server() {
    if [ -n "$(jobs -p)" ]; then
        kill $(jobs -p) 2> /dev/null || true
        wait
    fi
    docker rm --force --volumes "ouroblob-perf-server-$$" > /dev/null 2>&1 || true
    rm -rf "$work/data"
}

# Runs `ouroblob` with a config from the input, and logs to a file
run_ouroblob() {
    cat > "$work/data/$2.toml"
    "$root/target/release/ouroblob" "$1" "$work/data/$2.toml" 2> "$work/data/$2.log" &
}

# Starts three nodes with a disk each, so that each has a copy of everything. Oxia comes from the
# argument, as a line of their configs. `node_metrics` has the addresses of their metrics then
start_nodes() {
    local oxia=$1 listen node metrics
    node_metrics=()
    for node in 1 2 3; do
        mkdir -p "$work/data/node$node/disk1"
        listen=127.0.0.1:$(free_port)
        metrics=127.0.0.1:$(free_port)
        node_metrics+=("http://$metrics/metrics")
        run_ouroblob node "node$node" <<TOML
$oxia
id = $node
dir = "$work/data/node$node"
allow_unmounted = true
server = { listen = "$listen", slots = ${PERF_SLOTS:-4} }
metrics = { listen = "$metrics" }
TOML
    done
    for node in 1 2 3; do wait_until grep -q 'the node runs' "$work/data/node$node.log"; done
}

# Three nodes, a gateway and Oxia. PERF_OXIA_IMAGE and PERF_OXIA name another image and program for
# that
start_cluster() {
    local oxia listen
    oxia=127.0.0.1:$(free_port)
    docker run --detach --rm --name "ouroblob-perf-server-$$" --network host \
        "${PERF_OXIA_IMAGE:-oxia/oxia:0.18.0}" "${PERF_OXIA:-oxia}" standalone --shards 4 \
        --public-addr "$oxia" --metrics-addr 127.0.0.1:0 > /dev/null
    wait_until grep -q 'Started Grpc server' <(docker logs --follow "ouroblob-perf-server-$$" 2>&1)
    oxia="oxia = { address = \"$oxia\", namespace = \"default\" }"
    start_nodes "$oxia"
    listen=127.0.0.1:$(free_port)
    use_local_server "$listen"
    run_ouroblob gateway gateway <<TOML
$oxia
[gateway]
listen = "$listen"
[[gateway.keys]]
access_key = "$PERF_ACCESS_KEY"
secret_key = "$PERF_SECRET_KEY"
TOML
    wait_until grep -q 'the gateway runs' "$work/data/gateway.log"
}

# Three nodes, and Oxia with a namespace for the cluster and one for keys. PERF_OXIA_ADDRESS is where
# it is then
start_values() {
    local internal=127.0.0.1:$(free_port)
    PERF_OXIA_ADDRESS=127.0.0.1:$(free_port)
    cat > "$work/data/oxia.yaml" <<YAML
namespaces:
  - { name: ouroblob, initialShardCount: 4, replicationFactor: 1 }
  - { name: default, initialShardCount: 4, replicationFactor: 1, keySorting: natural }
servers: [{ public: "$PERF_OXIA_ADDRESS", internal: "$internal" }]
YAML
    docker run --detach --rm --name "ouroblob-perf-server-$$" --network host \
        --volume "$work/data/oxia.yaml:/perf/oxia.yaml:ro" "${PERF_OXIA_IMAGE:-oxia/oxia:0.18.0}" bash -c '
            oxia coordinator --conf /perf/oxia.yaml --internal-addr 127.0.0.1:0 --public-addr 127.0.0.1:0 \
                --metrics-addr 127.0.0.1:0 &
            exec oxia server --public-addr "$1" --internal-addr "$2" --metrics-addr 127.0.0.1:0
        ' oxia "$PERF_OXIA_ADDRESS" "$internal" > /dev/null
    wait_until grep -q 'Started Grpc server' <(docker logs --follow "ouroblob-perf-server-$$" 2>&1)
    start_nodes "oxia = { address = \"$PERF_OXIA_ADDRESS\", namespace = \"ouroblob\" }"
}

RUSTFS=rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620

# Another S3 server on this machine, with four disks, of which it can lose two
start_rustfs() {
    local listen=127.0.0.1:$(free_port)
    use_local_server "$listen"
    export RUSTFS_ACCESS_KEY=$PERF_ACCESS_KEY RUSTFS_SECRET_KEY=$PERF_SECRET_KEY
    mkdir "$work"/data/disk{1..4}
    docker run --detach --rm --name "ouroblob-perf-server-$$" --network host --user "$(id -u):$(id -g)" \
        --volume "$work/data:/data" --env RUSTFS_ACCESS_KEY --env RUSTFS_SECRET_KEY \
        --env RUSTFS_ADDRESS="$listen" --env RUSTFS_VOLUMES='/data/disk{1...4}' \
        --env RUSTFS_CONSOLE_ENABLE=false --env RUSTFS_STORAGE_CLASS_STANDARD=EC:2 \
        --env RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true --env RUSTFS_OBS_LOG_DIRECTORY= "$RUSTFS" > /dev/null
    wait_until curl --silent --fail "$PERF_ENDPOINT/health/ready"
}
