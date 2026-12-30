# Reads what run.sh has measured, and prints the median of the rounds as a table, with
# the smallest and the largest one of the requests/s.
BEGIN {
    FS = "\t"
    print "| Target | Workload | Size | At once | Request | Requests/s | MiB/s | p50 ms | p90 ms | p99 ms | first byte p50 | p90 | p99 | Errors | Load |"
    print "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
}
{
    key = $1 " | " $4 " | " $5 " | " $6 " | " $7
    if (!(key in rounds)) keys[++count] = key
    round = ++rounds[key]
    for (i = 8; i <= 15; i++) value[key, i, round] = $i
    load[key, round] = $3
    errors[key] += $16
}

# Of odd many, the one in the middle, and of others the mean of the two there
function median(key, i, values, n, j) {
    delete values
    n = rounds[key]
    if (value[key, i, 1] == "-") return "-"
    for (j = 1; j <= n; j++) values[j] = value[key, i, j] + 0
    asort(values)
    low = values[1]; high = values[n]
    return (values[int((n + 1) / 2)] + values[int(n / 2) + 1]) / 2
}
function short(number) { return number == "-" ? "-" : sprintf(number < 10 ? "%.2f" : number < 100 ? "%.1f" : "%.0f", number) }

END {
    for (k = 1; k <= count; k++) {
        key = keys[k]
        rate = short(median(key, 8)) " (" short(low) "–" short(high) ")"
        line = "| " key " | " rate
        for (i = 9; i <= 15; i++) line = line " | " short(median(key, i))
        low = high = load[key, 1]
        for (j = 2; j <= rounds[key]; j++) {
            if (load[key, j] < low) low = load[key, j]
            if (load[key, j] > high) high = load[key, j]
        }
        print line " | " errors[key] " | " low "–" high " |"
    }
}
