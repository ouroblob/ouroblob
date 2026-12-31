use super::*;

fn event(start: u64, request: KeyRequest, answer: KeyAnswer) -> KeyEvent {
    let (start, end) = (Duration::from_secs(start), Duration::from_secs(start + 1));
    KeyEvent { key: "key".to_owned(), client: 0, start, end, request, answer }
}

fn put(start: u64, value: u64, id: i64, modifications: i64) -> KeyEvent {
    let written = KeyAnswer::Put(Written { id, modifications });
    event(start, KeyRequest::Put(value, KeyCondition::None), written)
}

fn found(start: u64, value: u64, id: i64, modifications: i64) -> KeyEvent {
    event(start, KeyRequest::GetFresh, KeyAnswer::Found(Some((value, Written { id, modifications }))))
}

#[track_caller]
fn assert_right(events: &[KeyEvent]) {
    check_keys(events, Duration::ZERO).unwrap_or_else(|wrong| panic!("{wrong}"));
}

#[track_caller]
fn assert_wrong(events: &[KeyEvent], reason: &str) {
    let wrong = check_keys(events, Duration::ZERO).expect_err("it is wrong");
    assert!(wrong.reason.contains(reason), "{wrong}");
}

#[test]
fn test_versions_count_the_writes_since_the_key_was_created() {
    let delete = event(5, KeyRequest::Delete(None), KeyAnswer::Deleted);
    assert_right(&[put(1, 1, 10, 0), put(3, 2, 14, 1), delete.clone(), put(7, 3, 15, 0)]);
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 14, 2)], "no order");
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 14, 1), delete, put(7, 3, 15, 2)], "no order");
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 9, 1)], "later write is lower");
}

#[test]
fn test_a_write_has_one_version() {
    assert_right(&[put(1, 1, 10, 0), found(3, 1, 10, 0)]);
    assert_wrong(&[put(1, 1, 10, 0), found(3, 1, 11, 0)], "value 1 is");
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 10, 1)], "the same id");
}

#[test]
fn test_a_conflict_tells_what_is_there() {
    let write = |start, value, condition, answer| event(start, KeyRequest::Put(value, condition), answer);
    let absent = |found| write(3, 2, KeyCondition::Absent, KeyAnswer::Conflict(found));
    assert_right(&[put(1, 1, 10, 0), absent(Some(10))]);
    assert_wrong(&[put(1, 1, 10, 0), absent(None)], "no order");
    let old = write(5, 3, KeyCondition::Version(10), KeyAnswer::Conflict(Some(11)));
    assert_right(&[put(1, 1, 10, 0), put(3, 2, 11, 1), old.clone()]);
    let same = write(5, 3, KeyCondition::Version(11), KeyAnswer::Conflict(Some(11)));
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 11, 1), same], "no order");
    // It was a write without an answer that nobody has read
    let unknown = write(3, 2, KeyCondition::None, KeyAnswer::Unknown);
    assert_right(&[put(1, 1, 10, 0), unknown, old]);
}

#[test]
fn test_deletes() {
    let delete = |start, version, answer| event(start, KeyRequest::Delete(version), answer);
    assert_right(&[
        delete(1, None, KeyAnswer::NotFound),
        put(3, 1, 10, 0),
        delete(5, None, KeyAnswer::Deleted),
    ]);
    assert_wrong(&[put(1, 1, 10, 0), delete(3, None, KeyAnswer::NotFound)], "no order");
    assert_wrong(&[put(1, 1, 10, 0), put(3, 2, 11, 1), delete(5, Some(10), KeyAnswer::Deleted)], "no order");
    // A range can be empty
    assert_right(&[event(1, KeyRequest::DeleteRange, KeyAnswer::Deleted)]);
}

#[test]
fn test_a_value_goes_with_its_session() {
    let end = event(3, KeyRequest::EndSession(1), KeyAnswer::Unknown);
    let gone = event(5, KeyRequest::GetFresh, KeyAnswer::Found(None));
    assert_right(&[put(1, 1, 10, 0), end.clone(), gone.clone()]);
    assert_right(&[
        put(1, 1, 10, 0),
        end.clone(),
        found(5, 1, 10, 0),
        event(7, KeyRequest::GetFresh, KeyAnswer::Found(None)),
    ]);
    // It takes no other one with it
    assert_wrong(&[put(1, 1, 10, 0), put(2, 2, 11, 1), end, gone], "no order");
}

#[test]
fn test_what_has_failed() {
    let write = |answer| event(1, KeyRequest::Put(1, KeyCondition::None), answer);
    assert_right(&[write(KeyAnswer::Unknown), found(3, 1, 10, 0)]);
    assert_right(&[write(KeyAnswer::Unknown), event(3, KeyRequest::Get, KeyAnswer::Found(None))]);
    assert_right(&[write(KeyAnswer::NothingDone), event(3, KeyRequest::Get, KeyAnswer::Found(None))]);
    assert_wrong(&[write(KeyAnswer::NothingDone), found(3, 1, 10, 0)], "is there, but");
    let conflict = [
        put(1, 1, 10, 0),
        event(3, KeyRequest::Put(2, KeyCondition::Version(10)), KeyAnswer::Conflict(None)),
    ];
    assert_wrong(&[&conflict[..], &[found(5, 2, 11, 1)]].concat(), "is there, but");
}

#[test]
fn test_what_was_sent_twice() {
    let explained = |events: &[KeyEvent]| {
        check_keys(events, Duration::ZERO).expect_err("it is wrong if all was sent once");
        check_keys_sent_twice(events, Duration::ZERO)
    };
    let delete = |start, id, answer| event(start, KeyRequest::Delete(id), answer);
    // It comes back
    let back =
        [put(1, 1, 12, 0), found(2, 1, 10, 0), delete(3, None, KeyAnswer::Deleted), found(5, 1, 12, 0)];
    let slow = KeyEvent { end: Duration::from_secs(4), ..back[0].clone() };
    let back = [std::slice::from_ref(&slow), &back[1..]].concat();
    assert_eq!(explained(&back).expect("it is known"), [slow]);
    // It says that nothing has changed, but the first one was done
    let refused = event(3, KeyRequest::Put(2, KeyCondition::Version(10)), KeyAnswer::Conflict(Some(11)));
    let done = [put(1, 1, 10, 0), refused.clone(), found(5, 2, 11, 1)];
    assert_eq!(explained(&done).expect("it is known"), [refused]);
    let gone = delete(3, Some(10), KeyAnswer::Conflict(None));
    let none = event(5, KeyRequest::GetFresh, KeyAnswer::Found(None));
    let deleted = [put(1, 1, 10, 0), gone.clone(), found(2, 1, 10, 0), none.clone()];
    assert_eq!(explained(&deleted).expect("it is known"), [gone]);
    // A lost value is something else, and so is an old one
    explained(&[put(1, 1, 10, 0), none]).expect_err("nobody has deleted it");
    explained(&[put(1, 1, 10, 0), put(3, 2, 11, 1), found(5, 1, 10, 0)]).expect_err("it was replaced");
}

#[test]
fn test_only_what_is_not_fresh_can_be_old() {
    let old = found(5, 1, 10, 0);
    let events = [put(1, 1, 10, 0), put(3, 2, 11, 1), old.clone()];
    let staleness = Duration::from_secs(3);
    let wrong = check_keys(&events, staleness).expect_err("it is wrong");
    assert!(wrong.reason.contains("no order"), "{wrong}");
    // Only for others, as whoever writes knows it
    let other = KeyEvent { request: KeyRequest::Get, client: 1, ..old.clone() };
    check_keys(&[put(1, 1, 10, 0), put(3, 2, 11, 1), other], staleness).expect("it may be old");
    let own = KeyEvent { request: KeyRequest::Get, ..old };
    check_keys(&[put(1, 1, 10, 0), put(3, 2, 11, 1), own], staleness).expect_err("it is its own");
}
