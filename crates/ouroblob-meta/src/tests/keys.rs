use super::*;

/// In the order that both have for keys with as many `/`.
fn sorted(order: KeyOrder, keys: &[&str]) -> Vec<String> {
    let mut keys: Vec<_> = keys.iter().map(|key| (*key).to_owned()).collect();
    keys.sort_by(|a, b| order.compare(a, b));
    keys
}

#[test]
fn test_the_two_orders() {
    let keys = ["a/b", "a", "b", "a/", "a//", "a/b/c", "aa/b"];
    assert_eq!(sorted(KeyOrder::Natural, &keys), ["a", "a/", "a//", "a/b", "a/b/c", "aa/b", "b"]);
    assert_eq!(sorted(KeyOrder::Hierarchical, &keys), ["a", "b", "aa/b", "a/", "a/b", "a//", "a/b/c"]);
}

#[test]
fn test_ranges_leave_out_our_own_keys() {
    let all = [
        "",
        "a",
        "z",
        "a/b",
        "__ouroblob",
        "__ouroblob0",
        "__ouroblob/x",
        "__ouroblob/\u{10ffff}a",
        "~/~",
        "a/b/c",
    ];
    for order in [KeyOrder::Natural, KeyOrder::Hierarchical] {
        for (start, end) in all.iter().flat_map(|start| all.iter().map(move |end| (*start, *end))) {
            let is_in = |key: &str, start: &str, end: &str| {
                order.compare(key, start).is_ge() && (end.is_empty() || order.compare(key, end).is_lt())
            };
            let parts = around_hidden(order, start, end);
            for key in [
                "",
                "a",
                "b",
                "__ouroblob",
                "__ouroblob0",
                "a/b",
                "~/a",
                "b/c/d",
                "__ouroblob/a",
                "__ouroblob/z",
            ] {
                let expected = is_in(key, start, end) && !key.starts_with(HIDDEN);
                let count = parts.iter().filter(|(start, end)| is_in(key, start, end)).count();
                assert_eq!(
                    count,
                    usize::from(expected),
                    "{key:?} from {start:?} to {end:?}, {order:?}: {parts:?}"
                );
            }
        }
    }
}
