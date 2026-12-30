# The servers that run.sh can measure. It has `work`, a directory, and `root`, that of the
# repository.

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
        memory) cargo build --release --package ouroblob-gateway --example memory ;;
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

# Three nodes with a disk each, so that each has a copy of everything, a gateway and Oxia
start_cluster() {
    local oxia listen node
    oxia=127.0.0.1:$(free_port)
    docker run --detach --rm --name "ouroblob-perf-server-$$" --network host oxia/oxia:0.18.0 \
        oxia standalone --shards 4 --public-addr "$oxia" --metrics-addr 127.0.0.1:0 > /dev/null
    wait_until grep -q 'Started Grpc server' <(docker logs --follow "ouroblob-perf-server-$$" 2>&1)
    oxia="oxia = { address = \"$oxia\", namespace = \"default\" }"
    for node in 1 2 3; do
        mkdir -p "$work/data/node$node/disk1"
        listen=127.0.0.1:$(free_port)
        run_ouroblob node "node$node" <<TOML
$oxia
id = $node
dir = "$work/data/node$node"
allow_unmounted = true
server = { listen = "$listen", slots = ${PERF_SLOTS:-4} }
TOML
    done
    for node in 1 2 3; do wait_until grep -q 'the node runs' "$work/data/node$node.log"; done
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

# The gateway with a store in memory, which shows what the gateway itself costs
start_memory() {
    use_local_server "127.0.0.1:$(free_port)"
    "$root/target/release/examples/memory" "${PERF_ENDPOINT#*://}" "$PERF_ACCESS_KEY:$PERF_SECRET_KEY" \
        > "$work/data/memory.log" 2>&1 &
    wait_until grep -q : "$work/data/memory.log"
}
