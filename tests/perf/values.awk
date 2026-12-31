# Reads what values.sh has measured, and prints the median of the rounds as a table, with the
# smallest and the largest one of the requests/s. Refusals and errors are those of all rounds together.
BEGIN {
    FS = "\t"
    print "| Program | Request | Bytes | At once | Threads | Requests/s | MiB/s | p50 ms | p99 ms | p99.9 ms | Longest ms | Refused | Errors | CPU of the client, µs each | CPU of the nodes, µs each | Refused by a slot | Most in a slot, MiB | Load |"
    print "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|"
}
{
    # The numbers of all rounds are at the places of their columns
    key = $4 " | " $5 " | " $6 " | " $7 SUBSEP $1
    if (!(key in rounds)) keys[++count] = key
    round = ++rounds[key]
    for (i = 3; i <= NF; i++) value[key, i, round] = $i
    refusals[key] = $19 == "-" ? "-" : refusals[key] + $19
    if ($20 != "-" && $20 + 0 > most[key] + 0) most[key] = $20
    refused[key] += $14
    errors[key] += $15
}

# Of odd many, the one in the middle, and of others the mean of the two there
function median(key, i, values, n, j) {
    n = 0
    for (j = 1; j <= rounds[key]; j++) if (value[key, i, j] != "-") values[++n] = value[key, i, j] + 0
    if (!n) return "-"
    asort(values)
    low = values[1]; high = values[n]
    return (values[int((n + 1) / 2)] + values[int(n / 2) + 1]) / 2
}
function short(number) { return number == "-" ? "-" : sprintf(number < 10 ? "%.2f" : number < 100 ? "%.1f" : "%.0f", number) }

END {
    for (k = 1; k <= count; k++) {
        key = keys[k]
        split(key, parts, SUBSEP)
        rate = short(median(key, 8)) " (" short(low) "–" short(high) ")"
        line = "| " parts[2] " | " parts[1] " | " rate
        for (i = 9; i <= 13; i++) line = line " | " short(median(key, i))
        line = line " | " refused[key] " | " errors[key]
        for (i = 17; i <= 18; i++) line = line " | " short(median(key, i))
        # The nodes count for all requests of a run, with those that don't end up in it
        line = line " | " refusals[key] " | " (most[key] == "" ? "-" : sprintf("%.1f", most[key] / 1048576))
        median(key, 3)
        print line " | " low "–" high " |"
    }
}
