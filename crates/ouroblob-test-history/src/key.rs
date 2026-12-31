use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::Answer;
use crate::Condition;
use crate::Event;
use crate::Request;
use crate::Wrong;
use crate::check::check_object;

/// A call about one key, and what its client was told. A call about many is one for each of them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyEvent {
    /// The key, and its partition if it has one.
    pub key: String,
    /// The number of the client, which has a cache of its own.
    pub client: usize,
    /// When it was called, since the start of the test. No two times are the same.
    pub start: Duration,
    /// When the answer was there.
    pub end: Duration,
    /// What was called.
    pub request: KeyRequest,
    /// What the client was told.
    pub answer: KeyAnswer,
}

/// What a client asks for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyRequest {
    /// To write this value. No two writes have the same.
    Put(u64, KeyCondition),
    /// To read, also from the cache.
    Get,
    /// To read, but not from the cache. A list or a scan is one for each key that could be in it.
    GetFresh,
    /// To delete, only this version if there is one.
    Delete(Option<i64>),
    /// To delete a range that the key is in.
    DeleteRange,
    /// To end the session that this value belongs to. Its answer is `Unknown`, as nobody is told when
    /// the value goes, or whether it was still there.
    EndSession(u64),
}

/// What must be there for a put.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyCondition {
    /// Anything, or nothing.
    None,
    /// Nothing.
    Absent,
    /// The write with this id.
    Version(i64),
}

/// What tells one write from all others.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Written {
    /// The id of the version. It grows with each write.
    pub id: i64,
    /// How often the key was written before, since it was created.
    pub modifications: i64,
}

/// What a client hears.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyAnswer {
    /// It is written, with this version.
    Put(Written),
    /// It is gone now, also if it was before.
    Deleted,
    /// The value and its version, or that there is none.
    Found(Option<(u64, Written)>),
    /// The condition isn't met, as there is this version, or none.
    Conflict(Option<i64>),
    /// There is nothing to delete.
    NotFound,
    /// It has failed, and nothing has changed.
    NothingDone,
    /// The value is something that nobody has written, such as parts of two.
    Damaged(String),
    /// Nobody knows whether it was done. It may be, also later.
    Unknown,
}

/// Checks that each key was like a single one that does one thing at a time, as
/// [`check`](crate::check) does it for objects. What a client reads may be old by `staleness`,
/// unless it asks for what is fresh.
///
/// And each write has a version of its own, whose id is higher than those before, and which counts
/// the writes since the key was created.
///
/// # Errors
///
/// When no order of the calls explains the answers, or it takes too long to find one.
pub fn check_keys(events: &[KeyEvent], staleness: Duration) -> Result<(), Wrong> {
    let mut keys = BTreeMap::<_, Vec<_>>::new();
    for event in events {
        keys.entry(&event.key).or_default().push(event);
    }
    for (key, mut events) in keys {
        events.sort_by_key(|event| event.start);
        let (calls, checked) = check_key(&events, staleness);
        if let Err(reason) = checked {
            let versions = events.iter().filter_map(|event| match &event.answer {
                KeyAnswer::Put(written) => Some(format!("{:?} is {written:?}", event.request)),
                KeyAnswer::Found(Some((value, written))) => Some(format!("{value} was read as {written:?}")),
                _ => None,
            });
            let versions = versions.collect::<Vec<_>>().join("\n  ");
            let reason = format!("{reason}\n  {versions}");
            return Err(Wrong { name: key.clone(), reason, events: calls });
        }
    }
    Ok(())
}

/// Like [`check_keys`], but if that fails, it looks whether the answers can be true if the client of
/// the store has sent some changes twice, and tells only what the second one has heard. Returns as few
/// of these as it needs.
///
/// Each of the two is done or not, at any time from the call on. So a value can come back, a put can
/// say that nothing has changed although its value was there, and a delete can take away what is newer.
///
/// # Errors
///
/// When that doesn't explain it either, with what [`check_keys`] says.
pub fn check_keys_sent_twice(events: &[KeyEvent], staleness: Duration) -> Result<Vec<KeyEvent>, Wrong> {
    let mut keys = BTreeMap::<_, Vec<_>>::new();
    for event in events {
        keys.entry(&event.key).or_default().push(event.clone());
    }
    let mut all = Vec::new();
    for events in keys.values() {
        let Err(wrong) = check_keys(events, staleness) else { continue };
        let is_change = |event: &KeyEvent| {
            matches!(event.request, KeyRequest::Put(..) | KeyRequest::Delete(_) | KeyRequest::DeleteRange)
        };
        let mut twice: Vec<_> = (0..events.len()).filter(|index| is_change(&events[*index])).collect();
        let explains = |twice: &[usize]| check_keys(&sent_twice(events, twice), staleness).is_ok();
        if !explains(&twice) {
            return Err(wrong);
        }
        // Large parts first, as most of them aren't needed
        let mut size = twice.len();
        while size > 0 {
            let mut at = 0;
            while at < twice.len() {
                let mut fewer = twice.clone();
                fewer.drain(at..twice.len().min(at + size));
                if explains(&fewer) { twice = fewer } else { at += size }
            }
            size /= 2;
        }
        all.extend(twice.into_iter().map(|index| events[index].clone()));
    }
    Ok(all)
}

/// Adds a second one to these changes, of which nobody has heard. The value of a put is another one
/// then, which is found with all versions that its answer doesn't tell.
fn sent_twice(events: &[KeyEvent], twice: &[usize]) -> Vec<KeyEvent> {
    const SECOND: u64 = 1 << 63;
    let mut all = events.to_vec();
    for index in twice {
        let mut second = KeyEvent { answer: KeyAnswer::Unknown, ..events[*index].clone() };
        if let KeyRequest::Put(value, condition) = second.request {
            let ids = events.iter().filter_map(|event| match event.answer {
                KeyAnswer::Found(Some((found, written))) if found == value => Some(written.id),
                _ => None,
            });
            let told = match events[*index].answer {
                KeyAnswer::Put(written) => Some(written.id),
                KeyAnswer::Unknown => ids.min(),
                _ => None,
            };
            for event in &mut all {
                match &mut event.answer {
                    KeyAnswer::Found(Some((found, written)))
                        if *found == value && Some(written.id) != told =>
                    {
                        *found |= SECOND;
                    }
                    _ => {}
                }
            }
            let ends = events.iter().filter(|event| event.request == KeyRequest::EndSession(value));
            let ends =
                ends.map(|end| KeyEvent { request: KeyRequest::EndSession(value | SECOND), ..end.clone() });
            all.extend(ends);
            second.request = KeyRequest::Put(value | SECOND, condition);
        }
        all.push(second);
    }
    all
}

/// Turns the calls into those about an object, whose versions are the values.
fn check_key(events: &[&KeyEvent], staleness: Duration) -> (Vec<Event>, Result<(), String>) {
    let mut versions = HashMap::<u64, Written>::new();
    let mut values = HashMap::<i64, u64>::new();
    let mut reason = None;
    for event in events {
        let (value, written) = match (&event.request, &event.answer) {
            (KeyRequest::Put(value, _), KeyAnswer::Put(written)) => (*value, *written),
            (_, KeyAnswer::Found(Some((value, written)))) => (*value, *written),
            _ => continue,
        };
        let other = versions.insert(value, written).filter(|other| *other != written);
        let same = values.insert(written.id, value).filter(|same| *same != value);
        if let Some(other) = other {
            reason.get_or_insert(format!("value {value} is {written:?} and {other:?}"));
        }
        if let Some(same) = same {
            reason.get_or_insert(format!("values {value} and {same} have the same id {}", written.id));
        }
    }
    // Only `Unknown` leaves it open
    for event in events {
        if let (KeyRequest::Put(value, _), KeyAnswer::Conflict(_) | KeyAnswer::NothingDone) =
            (&event.request, &event.answer)
            && versions.contains_key(value)
        {
            reason = Some(format!("value {value} is there, but its put has said {:?}", event.answer));
        }
    }
    // An id that nobody has seen with a value can only be that of a write without an answer
    let value_of = |id: &i64| values.get(id).copied();
    let calls = events.iter().filter_map(|event| {
        let is = |id: &i64| Condition::Is(value_of(id).unwrap_or(u64::MAX));
        let request = match &event.request {
            KeyRequest::Get => Request::Read,
            // Nothing that isn't fresh explains a list
            KeyRequest::GetFresh => Request::List,
            KeyRequest::Put(value, KeyCondition::None) => Request::Write(*value, Condition::None),
            KeyRequest::Put(value, KeyCondition::Absent) => Request::Write(*value, Condition::Absent),
            KeyRequest::Put(value, KeyCondition::Version(id)) => Request::Write(*value, is(id)),
            // If the store repeats it, the second one can find nothing, but it is gone all the same
            KeyRequest::Delete(None) | KeyRequest::DeleteRange => Request::Delete(Condition::None),
            KeyRequest::EndSession(value) => Request::Delete(Condition::Is(*value)),
            KeyRequest::Delete(Some(id)) => Request::Delete(is(id)),
        };
        let (request, answer) = match &event.answer {
            KeyAnswer::Put(_) | KeyAnswer::Deleted => (request, Answer::Done),
            KeyAnswer::Found(found) => (request, Answer::Found(found.map(|(value, _)| value))),
            KeyAnswer::Conflict(None) => (request, Answer::RefusedFor(None)),
            KeyAnswer::Conflict(Some(id)) => {
                (request, value_of(id).map_or(Answer::Refused, |value| Answer::RefusedFor(Some(value))))
            }
            // The same as if it was read
            KeyAnswer::NotFound => (Request::List, Answer::Found(None)),
            // A read says nothing then, and a write must never be seen
            KeyAnswer::NothingDone => return None,
            KeyAnswer::Unknown if matches!(request, Request::Read | Request::List) => return None,
            KeyAnswer::Unknown => (request, Answer::Unknown),
            KeyAnswer::Damaged(what) => (request, Answer::Damaged(what.clone())),
        };
        Some(Event {
            name: event.key.clone(),
            gateway: event.client,
            start: event.start,
            end: event.end,
            request,
            answer,
        })
    });
    let calls: Vec<_> = calls.collect();
    if let Some(reason) = reason {
        return (calls, Err(reason));
    }
    let writes = calls.iter().filter_map(|call| match call.request {
        Request::Write(value, _) => Some((call, versions.get(&value)?)),
        _ => None,
    });
    let writes: Vec<_> = writes.collect();
    for (first, before) in &writes {
        let is_done = first.answer == Answer::Done;
        if let Some((second, _)) =
            writes.iter().find(|(second, after)| is_done && first.end < second.start && after.id < before.id)
        {
            let reason = format!("the id of a later write is lower:\n  {first}\n  {second}");
            return (calls.clone(), Err(reason));
        }
    }
    let may_follow = |before: Option<u64>, new: u64| {
        let Some(new) = versions.get(&new) else { return true };
        match before {
            None => new.modifications == 0,
            Some(before) => versions.get(&before).map_or(new.modifications > 0, |before| {
                before.id < new.id && before.modifications + 1 == new.modifications
            }),
        }
    };
    let checked = check_object(&calls, staleness, None, may_follow);
    (calls, checked)
}

#[cfg(test)]
#[path = "tests/key.rs"]
mod tests;
