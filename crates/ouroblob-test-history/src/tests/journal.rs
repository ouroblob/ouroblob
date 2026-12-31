use super::*;

fn event(start: u64, end: u64, client: usize, call: JournalCall, answer: JournalAnswer) -> JournalEvent {
    JournalEvent { client, start: Duration::from_secs(start), end: Duration::from_secs(end), call, answer }
}

fn append(start: u64, end: u64, client: usize, record: u64, number: u64) -> JournalEvent {
    event(start, end, client, JournalCall::Append(record), JournalAnswer::Appended(number))
}

fn read(start: u64, from: u64, entries: &[(u64, u64)]) -> JournalEvent {
    event(start, start + 1, 9, JournalCall::Read(from), JournalAnswer::Entries(entries.to_vec()))
}

fn follow(start: u64, end: u64, entries: &[(u64, u64)]) -> JournalEvent {
    event(start, end, 9, JournalCall::Follow(0), JournalAnswer::Entries(entries.to_vec()))
}

#[track_caller]
fn assert_wrong(events: &[JournalEvent], reason: &str) {
    let wrong = check_journal(events).expect_err("it is wrong");
    assert!(wrong.contains(reason), "{wrong}");
}

/// Three records in 10 seconds, with a gap in their numbers.
fn three() -> [JournalEvent; 3] {
    [append(1, 2, 0, 1, 1), append(3, 4, 1, 2, 2), append(5, 6, 0, 3, 7)]
}

#[test]
fn test_reads_have_all() {
    let with = |event| [&three()[..], &[event]].concat();
    check_journal(&with(read(10, 0, &[(1, 1), (2, 2), (7, 3)]))).expect("it is right");
    check_journal(&with(read(10, 2, &[(2, 2), (7, 3)]))).expect("it is right");
    assert_wrong(&with(read(10, 0, &[(1, 1), (7, 3)])), "is missing");
    assert_wrong(&with(read(10, 0, &[(1, 1), (2, 2)])), "is missing");
    assert_wrong(&with(read(10, 2, &[(1, 1), (2, 2), (7, 3)])), "before 2");
    // The last one was only on its way
    check_journal(&with(read(5, 0, &[(1, 1), (2, 2)]))).expect("it is right");
    let broken = event(10, 11, 9, JournalCall::Read(0), JournalAnswer::Broken(vec![(1, 1)]));
    check_journal(&with(broken)).expect("it is right");
}

#[test]
fn test_who_follows_sees_all_before_the_last_one() {
    let with = |event| [&three()[..], &[event]].concat();
    check_journal(&with(follow(0, 20, &[(1, 1), (2, 2)]))).expect("the last one is still to come");
    assert_wrong(&with(follow(0, 20, &[(1, 1), (7, 3)])), "is missing");
}

#[test]
fn test_each_record_is_there_once() {
    let with = |event| [&three()[..], &[event]].concat();
    assert_wrong(&with(read(10, 0, &[(1, 1), (2, 2), (7, 3), (8, 3)])), "has the numbers");
    assert_wrong(&with(read(10, 0, &[(1, 1), (2, 3), (7, 3)])), "has the");
    assert_wrong(&with(read(10, 0, &[(2, 2), (1, 1), (7, 3)])), "don't grow");
    assert_wrong(&with(read(10, 0, &[(1, 1), (2, 2), (3, 4), (7, 3)])), "nobody has appended");
}

#[test]
fn test_the_order_of_appends() {
    assert_wrong(&[append(1, 2, 0, 1, 5), append(3, 4, 1, 2, 4)], "lower number");
    // At the same time, only those of one client have an order
    check_journal(&[append(1, 9, 0, 1, 5), append(3, 8, 1, 2, 4)]).expect("it is right");
    assert_wrong(&[append(1, 9, 0, 1, 5), append(3, 8, 0, 2, 4)], "lower number");
}

#[test]
fn test_appends_without_an_answer() {
    let unknown = |answer| event(1, 2, 0, JournalCall::Append(1), answer);
    // It can come late, once, or never
    let with = |client, entries| {
        check_journal(&[unknown(JournalAnswer::Unknown), append(3, 4, client, 2, 4), read(5, 0, entries)])
    };
    for entries in [&[(4, 2)][..], &[(3, 1), (4, 2)]] {
        with(0, entries).expect("it is right");
    }
    // Only what another client appends doesn't wait for it
    with(1, &[(4, 2), (5, 1)]).expect("it is right");
    with(0, &[(4, 2), (5, 1)]).expect_err("they change places");
    let nothing = [unknown(JournalAnswer::NothingDone), read(5, 0, &[(3, 1)])];
    assert_wrong(&nothing, "nothing was done");
}

#[test]
fn test_only_what_is_trimmed_is_missing() {
    let trim = event(7, 8, 0, JournalCall::Trim(7), JournalAnswer::Done);
    let with = |event| [&three()[..], &[trim.clone(), event]].concat();
    check_journal(&with(read(10, 0, &[(2, 2), (7, 3)]))).expect("whole bundles are trimmed");
    check_journal(&with(read(10, 0, &[(7, 3)]))).expect("it is right");
    assert_wrong(&with(read(10, 0, &[])), "is missing");
    assert_wrong(&with(read(10, 0, &[(1, 1), (7, 3)])), "is missing");
    let trimmed = |first| event(10, 11, 9, JournalCall::Read(0), JournalAnswer::Trimmed(vec![], first));
    check_journal(&with(trimmed(7))).expect("it is right");
    assert_wrong(&with(trimmed(8)), "can't begin");
}
