use super::*;

const LONG: Duration = Duration::from_secs(3600);

fn cache(limit: usize, max_age: Duration) -> Cache {
    let mut cache = Cache::new(NonZeroUsize::new(limit).expect("not zero"), max_age);
    cache.turn_on();
    cache
}

fn value(text: &'static str) -> Option<Bytes> {
    Some(Bytes::from_static(text.as_bytes()))
}

fn read(cache: &mut Cache, key: &str, answer: Option<Bytes>) {
    let read = cache.begin_read(key);
    cache.end_read(key, read, answer);
}

#[test]
fn test_it_knows_a_value_and_that_there_is_none() {
    let mut cache = cache(10, LONG);
    assert_eq!(cache.get("a"), None);
    read(&mut cache, "a", value("1"));
    read(&mut cache, "b", None);
    assert_eq!(cache.get("a"), Some(value("1")));
    assert_eq!(cache.get("b"), Some(None));
}

#[test]
fn test_the_one_not_used_for_the_longest_time_goes_when_it_is_full() {
    let mut cache = cache(2, LONG);
    read(&mut cache, "a", None);
    read(&mut cache, "b", None);
    assert!(cache.get("a").is_some());
    read(&mut cache, "c", None);
    assert_eq!(["a", "b", "c"].map(|key| cache.get(key).is_some()), [true, false, true]);
}

#[test]
fn test_it_forgets_what_has_changed() {
    let mut cache = cache(10, LONG);
    read(&mut cache, "a", None);
    read(&mut cache, "b", None);
    cache.forget("a");
    assert_eq!(["a", "b"].map(|key| cache.get(key).is_some()), [false, true]);
    cache.clear();
    assert_eq!(cache.get("b"), None);
}

#[test]
fn test_an_answer_from_before_a_change_is_not_kept() {
    let changes: [fn(&mut Cache); 3] = [
        |cache| cache.forget("a"),
        Cache::clear,
        |cache| {
            cache.turn_off();
            cache.turn_on();
        },
    ];
    for change in changes {
        let mut cache = cache(10, LONG);
        let old = cache.begin_read("a");
        assert_eq!(cache.get("a"), None, "it has no answer yet");
        change(&mut cache);
        cache.end_read("a", old, value("old"));
        assert_eq!(cache.get("a"), None);
    }
}

#[test]
fn test_a_late_answer_does_not_replace_that_of_a_later_read() {
    let mut cache = cache(10, LONG);
    let old = cache.begin_read("a");
    cache.forget("a");
    let new = cache.begin_read("a");
    cache.end_read("a", old, value("old"));
    assert_eq!(cache.get("a"), None);
    cache.end_read("a", new, value("new"));
    cache.end_read("a", old, value("old"));
    assert_eq!(cache.get("a"), Some(value("new")));
}

#[test]
fn test_it_keeps_nothing_while_it_is_off() {
    let mut cache = cache(10, LONG);
    read(&mut cache, "a", None);
    cache.turn_off();
    assert_eq!(cache.get("a"), None);
    let early = cache.begin_read("a");
    cache.turn_on();
    cache.end_read("a", early, None);
    assert_eq!(cache.get("a"), None, "a change since then may not have been heard of");
}

#[test]
fn test_the_age_counts_from_the_begin_of_the_read() {
    let mut cache = cache(10, Duration::from_millis(500));
    read(&mut cache, "a", None);
    assert!(cache.get("a").is_some());
    let slow = cache.begin_read("b");
    std::thread::sleep(Duration::from_millis(500));
    cache.end_read("b", slow, None);
    assert_eq!(["a", "b"].map(|key| cache.get(key)), [None, None]);
}

#[test]
fn test_the_list_of_the_nodes_is_forgotten_with_each_of_its_records() {
    let node = key::node_online(ouroblob_types::NodeId::new(1));
    let mut cache = cache(10, LONG);
    for (changed, stays) in [(node.clone(), false), (key::stats(&node), false), ("node:other".into(), true)] {
        read(&mut cache, key::NODES, value("list"));
        cache.forget(&changed);
        assert_eq!(cache.get(key::NODES).is_some(), stays, "{changed}");
    }
}

#[test]
fn test_a_record_gets_old_while_the_machine_sleeps() {
    let mut cache = cache(10, LONG);
    read(&mut cache, "a", value("1"));
    let record = cache.records.get_mut("a").expect("it was read");
    // Only the clock has gone on
    record.since = Stopwatch::started_before(LONG);
    assert_eq!(cache.get("a"), None);
}
