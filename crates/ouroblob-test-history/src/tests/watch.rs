use super::*;

fn at(second: u64) -> Duration {
    Duration::from_secs(second)
}

fn put(key: &str, version: i64) -> Heard {
    Heard::Put(key.to_owned(), version)
}

/// Checks what came each second to somebody who watches `a/` since the second 10. `a/x` has
/// version 5 since the second 5, `a/y` has 8 since 20, and `a/z` was deleted then.
fn check(with_current: bool, heard: &[Heard]) -> Result<(), String> {
    let heard = heard.iter().zip(30..).map(|(heard, second)| (at(second), heard.clone())).collect();
    let watched = Watched { key: "a/".to_owned(), is_prefix: true, with_current, since: at(10), heard };
    let last = |version, second| Last { version, changed: at(second) };
    let keys = [
        ("a/x", last(Some(5), 5)),
        ("a/y", last(Some(8), 20)),
        ("a/z", last(None, 20)),
        ("b", last(Some(1), 20)),
    ];
    let keys = keys.map(|(key, last)| (key.to_owned(), last)).into();
    check_watch(&watched, &keys, |key, start, end| start <= key && key < end)
}

#[track_caller]
fn assert_wrong(with_current: bool, heard: &[Heard], reason: &str) {
    let wrong = check(with_current, heard).expect_err("it is wrong");
    assert!(wrong.contains(reason), "{wrong}");
}

#[test]
fn test_the_last_change_of_each_key_comes() {
    let gone = Heard::Delete("a/z".to_owned());
    check(false, &[put("a/y", 7), put("a/y", 8), gone.clone()]).expect("it is right");
    check(false, &[put("a/y", 8), put("a/z", 3), Heard::DeleteRange("a/z".into(), "b".into())])
        .expect("a range");
    assert_wrong(false, &[put("a/y", 7), gone.clone()], "last heard of Some(7)");
    assert_wrong(false, &[gone], "heard nothing");
    assert_wrong(false, &[put("a/y", 8)], "heard nothing");
    assert_wrong(false, &[put("a/y", 8), put("a/z", 3)], "last heard of Some(3)");
}

#[test]
fn test_what_was_there_comes_first() {
    let current = Heard::Current;
    check(true, &[put("a/x", 5), current.clone(), put("a/y", 8)]).expect("it never heard of a/z");
    assert_wrong(true, &[current.clone(), put("a/y", 8)], "heard nothing");
    assert_wrong(true, &[put("a/x", 5), put("a/y", 8)], "hasn't come");
    assert_wrong(false, &[current], "wasn't asked for");
}

#[test]
fn test_only_what_is_watched_and_never_back() {
    assert_wrong(false, &[put("b", 1)], "isn't watched");
    assert_wrong(false, &[put("a/q", 1)], "nobody has written");
    assert_wrong(false, &[put("a/y", 8), put("a/y", 7)], "goes back");
}

#[test]
fn test_changes_before_a_missed_can_be_lost() {
    check(false, &[Heard::Missed]).expect("it knows that it has missed some");
}
