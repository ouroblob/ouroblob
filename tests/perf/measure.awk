# Reads the requests that `warp` has recorded, and prints for each kind of them, with
# tabs: the kind, requests/s, MiB/s, the 50th, 90th and 99th percentile of the
# milliseconds until the end, the same until the first byte, the errors, and how many
# requests there were. What was done to prepare the workload doesn't count.
BEGIN { FS = "\t"; OFS = "\t" }

# Seconds of the day
function seconds(time, parts) {
    split(substr(time, 12), parts, /[:Z]/)
    return parts[1] * 3600 + parts[2] * 60 + parts[3]
}
# Negative if the end is before the start, and right also if midnight is between them
function since(start, end, took) {
    took = end - start
    return took < -43200 ? took + 86400 : took > 43200 ? took - 86400 : took
}
function percentile(values, count, part, at) {
    at = int(count * part)
    if (at < count * part) at++
    return count ? sprintf("%.3f", values[at] * 1000) : "-"
}

/^#/ { next }
NR == 1 { for (i = 1; i <= NF; i++) column[$i] = i; next }
{
    kind = $column["op"]
    if (workload ~ /^(get|range|stat|list|delete)$/ && kind == "PUT") next
    start = seconds($column["start"])
    # The objects for a mixed workload are all there before the first other request
    if (workload == "mixed" && !mixed) {
        if (kind == "PUT") next
        mixed = 1
    }
    if (!begun) { begun = 1; origin = start }
    # They aren't in the order of their starts
    if (since(origin, start) < earliest) earliest = since(origin, start)
    end = since(origin, seconds($column["end"]))
    if (!(kind in last) || end > last[kind]) last[kind] = end
    if ($column["error"] != "") { errors[kind]++; next }
    count[kind]++
    bytes[kind] += $column["bytes"]
    took[kind, count[kind]] = $column["duration_ns"] / 1e9
    if ($column["first_byte"] != "") {
        first[kind, ++firsts[kind]] = since(start, seconds($column["first_byte"]))
    }
}

function sorted(from, kind, count, to, i) {
    delete to
    for (i = 1; i <= count; i++) to[i] = from[kind, i]
    asort(to)
}

END {
    for (kind in last) {
        n = count[kind] + 0
        last[kind] -= earliest
        sorted(took, kind, n, all)
        line = kind OFS sprintf("%.1f", n / last[kind]) OFS sprintf("%.2f", bytes[kind] / last[kind] / 1048576)
        line = line OFS percentile(all, n, 0.5) OFS percentile(all, n, 0.9) OFS percentile(all, n, 0.99)
        n = firsts[kind] + 0
        sorted(first, kind, n, all)
        line = line OFS percentile(all, n, 0.5) OFS percentile(all, n, 0.9) OFS percentile(all, n, 0.99)
        print line, errors[kind] + 0, count[kind] + 0
    }
}
