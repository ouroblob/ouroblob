use super::*;

const ZERO: Duration = Duration::ZERO;

/// Returns a request at gateway 1 from `start` to `end`, in seconds.
fn event(start: u64, end: u64, request: Request, answer: Answer) -> Event {
    let (start, end) = (Duration::from_secs(start), Duration::from_secs(end));
    Event { name: "object".to_owned(), gateway: 1, start, end, request, answer }
}

fn write(start: u64, end: u64, version: u64, answer: Answer) -> Event {
    event(start, end, Request::Write(version, Condition::None), answer)
}

fn read(start: u64, end: u64, version: Option<u64>) -> Event {
    event(start, end, Request::Read, Answer::Found(version))
}

fn at(gateway: usize, event: Event) -> Event {
    Event { gateway, ..event }
}

#[track_caller]
fn assert_right(events: &[Event]) {
    check(events, ZERO).unwrap_or_else(|wrong| panic!("{wrong}"));
}

#[track_caller]
fn assert_wrong(events: &[Event], reason: &str) {
    let wrong = check(events, ZERO).expect_err("it is wrong");
    assert!(wrong.reason.contains(reason), "{wrong}");
}

const NO_ORDER: &str = "no order";

/// An object that comes back while it is still being written, as Oxia's client has sent the write
/// again. In milliseconds.
#[test]
fn test_a_write_to_nothing_can_count_twice_before_its_answer() {
    let event = |start, end, request, answer| {
        let (start, end) = (Duration::from_millis(start), Duration::from_millis(end));
        Event { start, end, ..event(0, 0, request, answer) }
    };
    let found = |start, version| event(start, start + 10, Request::List, Answer::Found(version));
    let write =
        |start, end, version| event(start, end, Request::Write(version, Condition::None), Answer::Done);
    let delete = |start| event(start, start + 10, Request::Delete(Condition::None), Answer::Done);
    let repeated = write(10, 1800, 1);
    let others =
        [found(600, Some(1)), write(900, 1000, 2), found(1010, Some(2)), delete(1100), found(1200, None)];
    let with = |repeated: &Event, others: &[Event]| [std::slice::from_ref(repeated), others].concat();
    let back = [&others[..], &[found(1900, Some(1))]].concat();
    let check_all = |events: &[Event]| check_but_repeats(events, ZERO);
    assert_wrong(&with(&repeated, &back), NO_ORDER);
    assert_eq!(check_all(&with(&repeated, &back)), Ok(vec![repeated.clone()]));
    // Nothing is said of what is right anyway
    assert_eq!(check_all(&with(&repeated, &others)), Ok(vec![]));
    // Also seen before its answer, and with the condition that there is nothing
    let early = [&others[..], &[found(1500, Some(1))]].concat();
    let absent = Event { request: Request::Write(1, Condition::Absent), ..repeated.clone() };
    assert_eq!(check_all(&with(&absent, &early)), Ok(vec![absent]));

    let is_wrong = |events: &[Event]| {
        let wrong = check_all(events).expect_err("that isn't known");
        assert!(wrong.reason.contains(NO_ORDER), "{wrong}");
    };
    // It comes back only after its answer, as somebody has seen that there was nothing since
    is_wrong(&with(&repeated, &[&others[..], &[found(1850, None), found(1900, Some(1))]].concat()));
    // It comes back over another version
    let over = [found(600, Some(1)), write(900, 1000, 2), found(1010, Some(2)), found(1900, Some(1))];
    is_wrong(&with(&repeated, &over));
    // Something was there before it
    is_wrong(&[&[write(1, 5, 3), found(6, Some(3))], &with(&repeated, &back)[..]].concat());
    // It comes back twice
    let again = [&back[..], &[delete(2000), found(2100, None), found(2200, Some(1))]].concat();
    is_wrong(&with(&repeated, &again));
    // Its answer came at once
    let soon = [found(120, Some(1)), delete(130), found(150, None), found(160, Some(1))];
    is_wrong(&with(&write(10, 110, 1), &soon));
    let soon = [found(25, Some(1)), delete(40), found(60, None), found(200, Some(1))];
    is_wrong(&with(&write(10, 110, 1), &soon));
    assert_eq!(check_all(&with(&write(10, 111, 1), &soon)), Ok(vec![write(10, 111, 1)]));
    // It needs another version, or was refused, or has no answer
    let other = Event { request: Request::Write(1, Condition::Is(9)), ..repeated.clone() };
    is_wrong(&with(&other, &back));
    is_wrong(&with(&Event { answer: Answer::Refused, ..repeated.clone() }, &back));
    is_wrong(&with(&Event { answer: Answer::Unknown, ..repeated.clone() }, &back));
    // Another one that is lost is still an error
    is_wrong(&[&with(&repeated, &back)[..], &[write(2000, 2010, 4), found(2100, None)]].concat());
}

#[test]
fn test_requests_at_the_same_time_can_have_any_order() {
    let writes = [write(1, 10, 1, Answer::Done), write(2, 9, 2, Answer::Done)];
    for last in [1, 2] {
        assert_right(
            &[&writes[..], &[read(3, 4, None), read(5, 6, Some(3 - last)), read(11, 12, Some(last))]]
                .concat(),
        );
    }
    assert_wrong(
        &[&writes[..], &[read(3, 4, Some(1)), read(5, 6, Some(2)), read(7, 8, Some(1))]].concat(),
        NO_ORDER,
    );
}

#[test]
fn test_a_confirmed_write_that_is_lost() {
    assert_wrong(&[write(1, 2, 1, Answer::Done), read(3, 4, None)], NO_ORDER);
    assert_wrong(
        &[write(1, 2, 1, Answer::Done), write(3, 4, 2, Answer::Done), read(5, 6, Some(1))],
        NO_ORDER,
    );
}

#[test]
fn test_versions_that_nobody_can_have_seen() {
    assert_wrong(&[read(1, 2, Some(7)), write(3, 4, 7, Answer::Done)], NO_ORDER);
    assert_wrong(&[read(1, 2, Some(7))], "nobody has written version 7");
    let torn = Answer::Damaged("half of it".to_owned());
    assert_wrong(&[write(1, 2, 1, Answer::Done), event(3, 4, Request::Read, torn)], "half of it");
    let refused = event(1, 2, Request::Write(1, Condition::Is(5)), Answer::Refused);
    assert_wrong(&[refused, read(3, 4, Some(1))], NO_ORDER);
}

#[test]
fn test_a_write_without_an_answer_counts_from_when_it_is_seen() {
    let lost = write(1, 2, 1, Answer::Unknown);
    assert_right(&[lost.clone(), read(3, 4, None)]);
    assert_right(&[lost.clone(), read(3, 4, None), read(5, 6, Some(1))]);
    assert_wrong(&[lost.clone(), read(3, 4, Some(1)), read(5, 6, None)], NO_ORDER);
    // It counts only once
    let other = write(5, 6, 2, Answer::Done);
    assert_wrong(&[lost, read(3, 4, Some(1)), other, read(7, 8, Some(1))], NO_ORDER);
}

#[test]
fn test_a_deleted_object_that_comes_back() {
    let delete = |answer| event(3, 4, Request::Delete(Condition::None), answer);
    let written = write(1, 2, 1, Answer::Done);
    assert_right(&[written.clone(), delete(Answer::Done), read(5, 6, None)]);
    assert_wrong(&[written.clone(), delete(Answer::Done), read(5, 6, Some(1))], NO_ORDER);
    let lost = delete(Answer::Unknown);
    assert_right(&[written.clone(), lost.clone(), read(5, 6, Some(1)), read(7, 8, None)]);
    assert_wrong(&[written, lost, read(5, 6, None), read(7, 8, Some(1))], NO_ORDER);
}

#[test]
fn test_a_delete_that_waits_while_there_is_nothing() {
    let delete = event(1, 10, Request::Delete(Condition::None), Answer::Done);
    assert_right(&[delete, read(2, 3, None), write(4, 5, 1, Answer::Done), read(11, 12, None)]);
}

#[test]
fn test_only_one_of_two_conditional_writes_succeeds() {
    for (condition, before) in [(Condition::Absent, None), (Condition::Is(1), Some(1))] {
        let first = write(1, 2, 1, Answer::Done);
        let mut events: Vec<_> = before.map(|_| first).into_iter().collect();
        let write =
            |version, answer| event(3 + version, 10 + version, Request::Write(version, condition), answer);
        events.extend([write(2, Answer::Done), write(3, Answer::Refused)]);
        assert_right(&events);
        events.push(write(4, Answer::Done));
        assert_wrong(&events, NO_ORDER);
        // Nobody has seen it, but it is why the others were refused
        events.truncate(before.iter().len());
        events.extend([write(5, Answer::Unknown), write(6, Answer::Refused), write(7, Answer::Refused)]);
        assert_right(&events);
    }
}

#[test]
fn test_a_condition_that_was_true() {
    let refused = event(3, 4, Request::Write(2, Condition::Is(1)), Answer::Refused);
    assert_wrong(&[write(1, 2, 1, Answer::Done), refused], NO_ORDER);
    let refused = event(3, 4, Request::Delete(Condition::Is(1)), Answer::Refused);
    assert_wrong(&[write(1, 2, 1, Answer::Done), refused], NO_ORDER);
    let refused = event(3, 4, Request::Write(2, Condition::Absent), Answer::Refused);
    assert_wrong(&[refused], NO_ORDER);
}

#[test]
fn test_other_gateways_may_be_late() {
    let late = Duration::from_secs(5);
    let writes = [write(1, 2, 1, Answer::Done), write(10, 11, 2, Answer::Done)];
    let is_right = |reads: &[Event]| check(&[&writes[..], reads].concat(), late).is_ok();
    assert!(is_right(&[at(2, read(15, 16, Some(1)))]));
    assert!(!is_right(&[at(2, read(17, 18, Some(1)))]), "too late");
    assert!(!is_right(&[at(1, read(12, 13, Some(1)))]), "the gateway has written it");
    assert!(is_right(&[at(2, read(12, 13, Some(2))), at(3, read(14, 15, Some(1)))]));
    assert!(!is_right(&[at(2, read(12, 13, Some(2))), at(2, read(14, 15, Some(1)))]), "it has read it");
    assert!(!is_right(&[at(2, read(8, 9, Some(2)))]), "it isn't written yet");
    let refused = event(12, 13, Request::Write(3, Condition::Is(2)), Answer::Refused);
    assert!(!is_right(&[at(2, refused)]), "a refusal is never late");
    let list = event(12, 13, Request::List, Answer::Found(Some(1)));
    assert!(!is_right(&[at(2, list)]), "a list is never late");
    assert!(!is_right(&[at(2, read(12, 13, None))]), "nor that there is none");
}

#[test]
fn test_a_read_is_never_older_than_a_list_of_its_gateway() {
    let late = Duration::from_secs(5);
    let writes = [write(1, 2, 1, Answer::Done), event(3, 4, Request::Delete(Condition::None), Answer::Done)];
    let list = |gateway| at(gateway, event(5, 6, Request::List, Answer::Found(None)));
    let is_right = |list| check(&[&writes[..], &[list, at(2, read(7, 8, Some(1)))]].concat(), late).is_ok();
    assert!(!is_right(list(2)), "it has just listed that it is gone");
    assert!(is_right(list(3)), "another one has");
}

/// Tries every order of every choice of requests, as the checker says that it does.
fn has_order(events: &[Event], done: &mut Vec<usize>, version: Option<u64>, staleness: Duration) -> bool {
    let is_required = |event: &Event| event.answer != Answer::Unknown;
    if (0..events.len()).all(|index| done.contains(&index) || !is_required(&events[index])) {
        return true;
    }
    (0..events.len()).any(|index| {
        let event = &events[index];
        let comes_before = |other: &Event| {
            let is_late = may_be_late(event) && event.gateway != other.gateway;
            is_required(other) && other.end + if is_late { staleness } else { ZERO } < event.start
        };
        if done.contains(&index)
            || (0..events.len()).any(|other| !done.contains(&other) && comes_before(&events[other]))
        {
            return false;
        }
        let Some(version) = next(event, version) else { return false };
        done.push(index);
        let found = has_order(events, done, version, staleness);
        done.pop();
        found
    })
}

#[test]
fn test_random_histories_against_every_order() {
    let mut state = 7_u64;
    let mut below = |limit: u64| {
        state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(0x1405_7b7e_f767_814f);
        (state >> 33) % limit
    };
    let mut counts = [0; 2];
    for _ in 0..20_000 {
        let staleness = Duration::from_secs([0, 8][below(2) as usize]);
        let mut times: Vec<_> = (0..12).collect();
        (1..12).rev().for_each(|index| times.swap(index, below(index as u64 + 1) as usize));
        let events: Vec<_> = (0..2 + below(5))
            .map(|index| {
                let found = Some(below(4)).filter(|version| *version > 0);
                let condition = [Condition::None, Condition::Absent, Condition::Is(1 + below(3))];
                let condition = condition[below(3) as usize];
                let answer = [Answer::Done, Answer::Done, Answer::Refused, Answer::Unknown];
                let answer = answer[below(4) as usize].clone();
                let (request, answer) = match below(5) {
                    _ if index < 3 => (Request::Write(index + 1, condition), answer),
                    0 => (Request::Delete(condition), answer),
                    one => {
                        let request = if one == 1 { Request::List } else { Request::Read };
                        (request, Answer::Found(found.filter(|version| *version <= index)))
                    }
                };
                let (one, other) = (times[2 * index as usize], times[2 * index as usize + 1]);
                at(below(2) as usize, event(one.min(other), one.max(other), request, answer))
            })
            .collect();
        let expected = has_order(&events, &mut Vec::new(), None, staleness);
        let found = check(&events, staleness);
        let written = |version| {
            events.iter().any(|event| matches!(event.request, Request::Write(found, _) if found == version))
        };
        if events
            .iter()
            .all(|event| !matches!(event.answer, Answer::Found(Some(version)) if !written(version)))
        {
            assert_eq!(found.is_ok(), expected, "{staleness:?} {events:#?}\n{found:?}");
            counts[usize::from(expected)] += 1;
        }
    }
    assert!(counts.iter().all(|count| *count > 1000), "{counts:?}");
}
