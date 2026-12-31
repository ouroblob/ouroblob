use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use crate::Answer;
use crate::Condition;
use crate::Event;
use crate::Request;

/// How many states of one object to look at before giving up.
const MAX_STATES: usize = 300_000;

/// Why a history can't be true.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wrong {
    /// The name of the object.
    pub name: String,
    /// What is wrong.
    pub reason: String,
    /// All that happened to the object, by the start.
    pub events: Vec<Event>,
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.reason)?;
        self.events.iter().try_for_each(|event| write!(f, "\n  {event}"))
    }
}

/// Checks that each object was like a single one that does one thing at a time.
///
/// So there must be an order of all requests in which each answer is right, and in which
/// a request that ended before another one began comes first. A read may see what
/// was replaced or deleted up to `staleness` before it began, but nothing older than what its
/// own gateway has said before. Only a version can be too old: that there is none is always true
/// at that moment, and so is a list. Requests without an answer may count at any time after
/// their start, or never.
///
/// # Errors
///
/// When there is no such order, or it takes too long to find out.
pub fn check(events: &[Event], staleness: Duration) -> Result<(), Wrong> {
    let mut objects = BTreeMap::<_, Vec<_>>::new();
    for event in events {
        // What failed to read says nothing
        if (&event.request, &event.answer) != (&Request::Read, &Answer::Unknown) {
            objects.entry(&event.name).or_default().push(event.clone());
        }
    }
    for (name, mut events) in objects {
        events.sort_by_key(|event| event.start);
        if let Err(reason) = check_object(&events, staleness, |_, _| true) {
            return Err(Wrong { name: name.clone(), reason, events });
        }
    }
    Ok(())
}

/// Requests in some order, up to some point.
#[derive(Clone)]
struct State {
    done: Vec<bool>,
    count: usize,
    version: Option<u64>,
}

/// Looks for the order. It goes through all that are possible, but doesn't come to the
/// same state twice. A write can only replace a version, or nothing, if `may_follow` says so of them.
pub(crate) fn check_object(
    events: &[Event],
    staleness: Duration,
    may_follow: impl Fn(Option<u64>, u64) -> bool,
) -> Result<(), String> {
    let next = |event: &Event, version: Option<u64>| {
        next(event, version).filter(|after| match (&event.request, after) {
            (Request::Write(..), Some(new)) if *after != version => may_follow(version, *new),
            _ => true,
        })
    };
    let mut written = HashSet::new();
    for event in events {
        if let Request::Write(version, _) = event.request
            && !written.insert(version)
        {
            return Err(format!("the test has written version {version} twice"));
        }
    }
    for event in events {
        match &event.answer {
            Answer::Damaged(what) => return Err(format!("damaged data: {what}")),
            Answer::Found(Some(version)) if !written.contains(version) => {
                return Err(format!("nobody has written version {version}"));
            }
            _ => {}
        }
    }

    let gateways = events.iter().map(|event| event.gateway + 1).max().unwrap_or(0);
    let is_required = |event: &Event| event.answer != Answer::Unknown;
    let required = events.iter().filter(|event| is_required(event)).count();
    let mut furthest = State { done: vec![false; events.len()], count: 0, version: None };
    let mut seen = HashSet::new();
    let mut stack = vec![furthest.clone()];
    while let Some(mut state) = stack.pop() {
        let possible = loop {
            // Those that nothing has to come before that isn't done yet
            let mut ends = vec![Duration::MAX; gateways];
            for (index, event) in events.iter().enumerate() {
                if !state.done[index] && is_required(event) {
                    ends[event.gateway] = ends[event.gateway].min(event.end);
                }
            }
            let first = ends.iter().copied().min().unwrap_or(Duration::MAX);
            let possible: Vec<_> = events
                .iter()
                .enumerate()
                .take_while(|(_, event)| event.start <= first.saturating_add(staleness))
                .filter(|(index, event)| {
                    let late = if may_be_late(event) { staleness } else { Duration::ZERO };
                    !state.done[*index]
                        && event.start <= first.saturating_add(late)
                        && event.start <= ends[event.gateway]
                })
                .collect();
            // What never changes anything can come as soon as it is true, so it needs no
            // second try
            let mut found_any = false;
            for (index, event) in &possible {
                if (matches!(event.request, Request::Read | Request::List)
                    || matches!(event.answer, Answer::Refused | Answer::RefusedFor(_)))
                    && next(event, state.version).is_some()
                {
                    state.done[*index] = true;
                    state.count += 1;
                    found_any = true;
                }
            }
            if !found_any {
                break possible;
            }
        };
        if state.count == required {
            return Ok(());
        }
        if !seen.insert((state.done.clone(), state.version)) {
            continue;
        }
        if seen.len() > MAX_STATES {
            return Err("there are too many ways to order this history".to_owned());
        }
        if state.count > furthest.count {
            furthest = state.clone();
        }
        // The last one is tried first: that with the earliest end
        let mut tries: Vec<_> = possible
            .iter()
            .filter_map(|(index, event)| {
                let version = next(event, state.version)?;
                // One without an answer only matters if something else needs it right then
                let is_needed = |(_, other): &(usize, &Event)| {
                    next(other, state.version).is_none() && next(other, version).is_some()
                };
                (is_required(event) || possible.iter().any(is_needed)).then_some((*index, *event, version))
            })
            .collect();
        tries.sort_by_key(|(_, event, _)| (is_required(event), std::cmp::Reverse(event.end)));
        for (index, event, version) in tries {
            let mut next = state.clone();
            next.done[index] = true;
            next.count += usize::from(is_required(event));
            next.version = version;
            stack.push(next);
        }
    }
    let left =
        events.iter().enumerate().filter(|(index, event)| !furthest.done[*index] && is_required(event));
    let first = left.min_by_key(|(_, event)| event.end).map(|(_, event)| event.to_string());
    Err(format!(
        "no order of the requests explains the answers. After {} of {required}, the object is {:?}, and \
         this can't come any more: {}",
        furthest.count,
        furthest.version,
        first.unwrap_or_default().trim_start()
    ))
}

/// Whether an answer may come from what a gateway remembers.
fn may_be_late(event: &Event) -> bool {
    event.request == Request::Read && event.answer != Answer::Found(None)
}

/// Returns the version after a request, or nothing if its answer can't be true then.
#[allow(clippy::option_option, reason = "no version is also one")]
fn next(event: &Event, version: Option<u64>) -> Option<Option<u64>> {
    let (condition, after) = match event.request {
        Request::Read | Request::List => return (event.answer == Answer::Found(version)).then_some(version),
        Request::Write(new, condition) => (condition, Some(new)),
        Request::Delete(condition) => (condition, None),
    };
    let is_met = match condition {
        Condition::None => true,
        Condition::Absent => version.is_none(),
        Condition::Present => version.is_some(),
        Condition::Is(expected) => version == Some(expected),
    };
    match event.answer {
        Answer::Done | Answer::Unknown => is_met.then_some(after),
        Answer::Refused => (!is_met).then_some(version),
        Answer::RefusedFor(found) => (!is_met && found == version).then_some(version),
        Answer::Found(_) | Answer::Damaged(_) => None,
    }
}

#[cfg(test)]
#[path = "tests/check.rs"]
mod tests;
