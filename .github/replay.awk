# Reads the log of `just sim-test`, and says for each test that has failed how to run it again
# with the same seed. If a test hasn't ended, it says which. ci.yml uses it.

{ gsub(/\033\[[0-9;]*m/, "") }

# Such as `Running tests/groups.rs (target/sim/sim/build/ouroblob-integration/d70a/out/groups-d70a)`,
# or `Running unittests src/lib.rs (...)`
/^ *Running .*\(target\// {
    package = $0
    sub(/.*\/build\//, "", package)
    sub(/\/.*/, "", package)
    file = $(NF - 1)
    program = "--lib"
    if (file ~ /^tests\//) {
        sub(/^tests\//, "", file)
        sub(/(\/main)?\.rs$/, "", file)
        program = "--test " file
    }
}

/^replay with .* cargo test / {
    split($0, parts, " cargo test ")
    sub(/^replay with /, "", parts[1])
    command = "RUSTFLAGS=\"--cfg compio_sim\" CARGO_TARGET_DIR=target/sim " parts[1] \
        " cargo test -p " package " " program " --profile sim "
    # The name that the simulator knows has no module
    name = parts[2]
    commands[++count] = command (name in full ? "-- --exact " full[name] : name)
}

/^test .* has been running for over / { slow[$2] = package }
/^test .* \.\.\. / {
    delete slow[$2]
    name = $2
    sub(/.*::/, "", name)
    if ($NF == "FAILED") full[name] = $2
}

END {
    if (count) print "Run what has failed again, on any machine:"
    for (i = 1; i <= count; i++) print commands[i]
    for (test in slow) print "It has not ended, and has no seed here: " test " of " slow[test]
    if (!count && !length(slow)) print "No simulated test has failed: see the log above"
}
