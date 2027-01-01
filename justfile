# Build and test tasks for ouroblob. CI runs these same recipes.

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests. Some need Docker.
test *args:
    cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Run the simulated tests over many seeds, each twice to check that it replays. Two of them take
# most of the time and check time limits, so they get a quarter of the seeds, if no test is named.
# The first seed is a new one each time, unless COMPIO_SIM_FIRST_SEED says which. With SIM_PART, only
# those of the compactor run, which take more than half of the time, or only the others.
[positional-arguments]
sim-test seeds="32" *args: seeds-check
    #!/bin/sh
    set -eu
    seeds=$1
    shift
    export RUSTFLAGS="--cfg compio_sim" CARGO_TARGET_DIR=target/sim COMPIO_SIM_CHECK_DETERMINISM=1
    # Behind those of CI, of the nights and of the long runs in a cluster
    new=$((1000000000 + $(od -An -N4 -tu4 /dev/urandom)))
    export COMPIO_SIM_FIRST_SEED="${COMPIO_SIM_FIRST_SEED:-$new}"
    echo "$seeds seeds from $COMPIO_SIM_FIRST_SEED"
    slow="test_a_slow_compactor_makes_groups test_a_read_ends_when_nodes_do_not_answer"
    sim() {
        COMPIO_SIM_SEEDS=$1
        export COMPIO_SIM_SEEDS
        shift
        (set -x; cargo test --tests --profile sim "$@")
    }
    compactor="-p ouroblob-compactor"
    others="-p ouroblob-catalog -p ouroblob-integration -p ouroblob-meta -p ouroblob-node -p ouroblob-shelf"
    case "${SIM_PART:-all}" in
    all) packages="$compactor $others" ;;
    compactor) packages=$compactor ;;
    others) packages=$others ;;
    *) echo "SIM_PART is all, compactor or others" >&2; exit 1 ;;
    esac
    case "$*" in
    "" | --no-fail-fast)
        # Both, also if something fails in the first one
        failed=0
        sim "$seeds" $packages "$@" -- --exact $(printf " --skip %s" $slow) || failed=1
        [ "$failed" = 0 ] || [ $# -gt 0 ] || exit 1
        # The slow ones are none of the compactor
        [ "$packages" != "$compactor" ] || exit "$failed"
        sim $(((seeds + 3) / 4)) -p ouroblob-integration --test groups -- --exact $slow || failed=1
        exit "$failed"
        ;;
    *) sim "$seeds" $packages "$@" ;;
    esac

# Check that no simulated test chooses its seed itself, which would make it ignore how many to try.
seeds-check:
    #!/bin/sh
    if grep -rnE 'run_once\(|compio_sim::(Sim|Builder)::|runner::Config::(new|default)\(' crates --include='*.rs'; then
        echo "these run with one seed only: use compio_sim::runner::Config::from_env() and run()" >&2
        exit 1
    fi
    # In the cluster, the slow ones get fewer. A test that got another name would get all again
    grep -v "^#" tests/cluster/seeds.txt | while read -r share program name; do
        if ! grep -rqE "fn ${name##*::}\\(" crates --include="*.rs"; then
            echo "tests/cluster/seeds.txt: there is no test $name" >&2
            exit 1
        fi
    done

# Run everything that the AWS command line does in the tests, on a cluster with a gateway.
# Needs Docker.
aws-test:
    cargo test -p ouroblob-cli --test s3 -- --ignored

# Let clients write and read while processes are killed and the network fails, for so many
# seconds. All that they are told must be true. Needs Docker.
consistency seconds="600":
    OUROBLOB_CONSISTENCY_SECONDS={{seconds}} cargo test -p ouroblob-cli --test consistency -- --ignored --nocapture test_all_answers_can_be_true

# The same for programs that use the crate: processes with keys, values and journals of their own
# read, write and watch them for so many seconds, while nodes, programs and Oxia are killed.
values-consistency seconds="600":
    OUROBLOB_CONSISTENCY_SECONDS={{seconds}} cargo test -p ouroblob-cli --test consistency -- --ignored --nocapture test_all_programs_can_be_right

# The same with three servers of Oxia, whose leaders are killed or stopped, so that another one takes
# their place. It says how often Oxia's client has sent a write twice.
leaders-consistency seconds="600":
    OUROBLOB_CONSISTENCY_SECONDS=60 cargo test -p ouroblob-meta --test keys_leaders -- --ignored --nocapture --test-threads 1
    OUROBLOB_CONSISTENCY_SECONDS={{seconds}} cargo test -p ouroblob-cli --test consistency -- --ignored --nocapture test_programs_are_right_while_leaders_change

# Compare the keys in memory, which the simulated tests use, with a real Oxia: the same random calls
# for so many seeds. It begins with another seed each time, unless one is given. Needs Docker.
keys-test seeds="100" first="":
    #!/bin/sh
    set -eu
    first="{{first}}"
    export KEYS_SEEDS={{seeds}} KEYS_FIRST_SEED="${first:-$(od -An -N4 -tu4 /dev/urandom | tr -d " ")}"
    echo "$KEYS_SEEDS seeds from $KEYS_FIRST_SEED"
    cargo test -p ouroblob-meta --test keys -- --nocapture

# Read ranges next to all places where something changes, such as the ends of chunks, also while a
# node is killed. Needs Docker.
ranges-test:
    cargo test -p ouroblob-cli --test objects -- --ignored --nocapture

# Give random input to all that parses what others have written, each test for so many seconds. It
# begins with another seed each time, unless one is given.
random seconds="60" seed="":
    #!/bin/sh
    set -eu
    seed="{{seed}}"
    export OUROBLOB_RANDOM_SECONDS={{seconds}} OUROBLOB_RANDOM_SEED="${seed:-$(od -An -N4 -tu4 /dev/urandom | tr -d " ")000000}"
    echo "random input from seed $OUROBLOB_RANDOM_SEED"
    cargo test -p ouroblob -p ouroblob-catalog -p ouroblob-meta -p ouroblob-s3 -p ouroblob-server -p ouroblob-shelf random::

# Upgrade a cluster from an older version of the program, which is at this path, to this one,
# while clients use it. Needs Docker.
[positional-arguments]
upgrade-test old:
    #!/bin/sh
    set -eu
    OUROBLOB_OLD=$(realpath "$1")
    export OUROBLOB_OLD
    for test in test_an_upgrade_without_a_stop test_an_upgrade_that_stops_halfway \
        test_programs_with_keys_wait_until_an_upgrade_is_finished; do
        cargo test -p ouroblob-cli --test upgrade -- --ignored --exact --nocapture "$test"
    done

# Let real disks fail, hang, fill up and be pulled out below a cluster. They are files, which it
# makes disks of with loop devices and device mapper. Needs root, or sudo without a password, and
# Docker. It takes one to two hours, and 20 GB of space.
disk-test *args:
    #!/bin/sh
    set -eu
    # An absolute path without links, as the kernel says it
    OUROBLOB_DISK_TEST=$(mkdir -p target && cd target && pwd -P)
    export OUROBLOB_DISK_TEST
    clean_up() {
        for folder in "$OUROBLOB_DISK_TEST"/ouroblob-test-disks-*; do
            [ ! -e "$folder" ] || tests/disks/disk.sh "$folder" clean-up || echo "can't remove the disks in $folder"
        done
    }
    trap clean_up EXIT
    trap 'exit 1' INT TERM
    tests/disks/disk.sh "$OUROBLOB_DISK_TEST/ouroblob-test-disks-0" check
    cargo test -p ouroblob-cli --test disks --no-run
    failed=
    for test in read written; do tests="${tests:-} test_a_disk_that_cannot_be_$test"; done
    for test in fails_for_good hangs is_pulled_out is_full; do tests="$tests test_a_disk_that_$test"; done
    for test in $tests; do
        case $test in *"{{args}}"*) ;; *) continue ;; esac
        cargo test -p ouroblob-cli --test disks -- --ignored --exact --nocapture "$test" || failed="$failed $test"
        clean_up
    done
    [ -z "$failed" ] || { echo "these have failed:$failed" >&2; exit 1; }

# Run the S3 tests of Ceph against a cluster with a gateway. Needs Docker.
[positional-arguments]
s3-tests *args:
    tests/s3/run.sh "$@"

# Measure the performance of a cluster with a gateway, or of another target of
# tests/perf/run.sh. Needs Docker, gawk, curl and zstd.
[positional-arguments]
perf target="cluster" *workloads:
    tests/perf/run.sh "$@"

# Build the image with the tests that run for long in a cluster: see tests/cluster.
tests-image tag="ouroblob-tests:dev" *args:
    docker build --tag {{tag}} --file tests/cluster/Dockerfile {{args}} .

# Build the container image.
image tag="ouroblob:dev" *args:
    docker build --tag {{tag}} {{args}} .

# Check the Helm chart and its alerts, if Helm is there.
chart:
    #!/bin/sh
    set -eu
    if ! command -v helm > /dev/null; then echo "skipped: no helm"; exit; fi
    for values in "" metrics.enabled=false metrics.serviceMonitor.enabled=true,metrics.serviceMonitor.labels.release=a,metrics.prometheusRule.enabled=true,metrics.prometheusRule.labels.release=a metrics.prometheusRule.enabled=true,compactor.enabled=false oxia.usersNamespace=true,oxia.shards=3,oxia.openPort=true oxia.usersNamespace=true,oxia.emptyDir=true oxia.address=oxia:6648,node.sync=true,node.reserve=7% gateway.enabled=false,compactor.enabled=false \
        compactor.interval=1m,compactor.minAge=48h,compactor.deleteDelay=1h,compactor.repairAfter=1h,compactor.checkInterval=7d,compactor.maxUsed=0,compactor.maxDifference=0.2,compactor.zoneSafeGroups=false,compactor.maxRate=9,compactor.repairRate=9,compactor.maxMemory=300 \
        cluster.secret=12345678901234567890123456789012,cluster.oldSecret=a cluster.existingSecret=a,cluster.insecureInternal=true,node.openDataPort=true,cluster.tlsSecret=b,cluster.tlsStep=accept-both,gateway.tlsSecret=c,gateway.moreKeys[0].accessKey=d,gateway.moreKeys[0].existingSecret=d,gateway.moreKeys[0].readOnly=true,gateway.moreKeys[0].buckets[0]=logs-* \
        oxia.address=oxia:6648,oxia.tokenSecret=a,oxia.tlsSecret=b,oxia.clientCertificate=true \
        gateway.domain=s3.test,gateway.region=a,gateway.threads=2,gateway.maxConnections=9,gateway.bufferMib=9 \
        archive.endpoint=https://s3.test,archive.bucket=a,archive.existingSecret=b \
        archive.endpoint=https://s3.test,archive.bucket=a,archive.existingSecret=b,archive.region=c,archive.caSecret=d,archive.bucketInHost=true,archive.after=30d,archive.keep=7d,archive.wait=48h,archive.readTimeout=9s; do
        helm lint --strict --quiet charts/ouroblob --set "$values"
        helm template ouroblob charts/ouroblob --set "$values" > /dev/null
    done
    tests/alerts/run.sh
    # A name or a type that is wrong isn't passed over
    for values in cluster.tlsSecrets=a cluster.tlsStep=both oxia.tokenSecret=a node.openDataPorts=true gateway.tls=a compactor.minage=1 metrics.prometheusRules=a archive.days=1 \
        archive.bucket=a,archive.endpoint=https://s3.test archive.bucket=a,archive.existingSecret=b \
        'gateway.moreKeys[0].accessKey=a,gateway.moreKeys[0].existingSecret=a,gateway.moreKeys[0].readonly=true' 'gateway.moreKeys[0].accessKey=a' 'gateway.moreKeys[0].existingSecret=a' cluster.tlsStep=use \
        'gateway.moreKeys[0].accessKey=a,gateway.moreKeys[0].existingSecret=a,gateway.moreKeys[0].buckets=logs'; do
        if helm template ouroblob charts/ouroblob --set "$values" > /dev/null 2>&1; then
            echo "the chart takes $values, which is wrong"; exit 1
        fi
    done
    # Pods that still run take the new config, so a key must mean the same whatever its place is
    of_admin() {
        helm template ouroblob charts/ouroblob --show-only templates/gateway.yaml --set "$1" |
            sed -n '/access_key = "admin"/,/read_only/p; s/.*mountPath: \(.*admin\)}/\1/p'
    }
    alone=$(of_admin 'gateway.moreKeys[0].accessKey=admin,gateway.moreKeys[0].existingSecret=of-admin')
    second=$(of_admin 'gateway.moreKeys[0].accessKey=a,gateway.moreKeys[0].existingSecret=a,gateway.moreKeys[0].readOnly=true,gateway.moreKeys[1].accessKey=admin,gateway.moreKeys[1].existingSecret=of-admin')
    if [ -z "$alone" ] || [ "$alone" != "$second" ]; then
        echo "a key of the chart depends on its place in the list"; exit 1
    fi
    # `gateway` was the name of `s3` before 0.3.0
    values=enabled=true,replicas=0,accessKey=a,secretKey=b,tlsSecret=c,service.port=80,resources.requests.cpu=2,moreKeys[0].accessKey=d,moreKeys[0].existingSecret=d
    of_name() {
        helm template ouroblob charts/ouroblob --set "cluster.existingSecret=a,$1.$(echo "$values" | sed "s/,/,$1./g")"
    }
    if [ "$(of_name s3)" != "$(of_name gateway)" ]; then
        echo "the values of the gateway mean something else under their old name"; exit 1
    fi
    for values in s3.enabled=false gateway.enabled=false; do
        if helm template ouroblob charts/ouroblob --set "$values" | grep -q gateway.toml; then
            echo "$values does nothing"; exit 1
        fi
    done

# Check that a tag such as v0.1.0 is the version of the program and of the chart.
[positional-arguments]
release-check tag:
    #!/bin/sh
    set -eu
    program=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
    chart=$(sed -n 's/^version: //p' charts/ouroblob/Chart.yaml)
    app=$(sed -n 's/^appVersion: //p' charts/ouroblob/Chart.yaml)
    echo "tag $1, Cargo.toml $program, chart $chart with appVersion $app"
    if [ "$1" != "v$program" ] || [ "$program" != "$chart" ] || [ "$program" != "$app" ]; then
        echo "these are not the same version" >&2
        exit 1
    fi

# Everything a change must pass before it lands. CI tries more seeds, and runs these side by
# side: what is added here must also be in .github/workflows/ci.yml.
check seeds="8": fmt-check lint chart test doc (sim-test seeds)
