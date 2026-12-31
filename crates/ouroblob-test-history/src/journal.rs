use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

/// A call to one journal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEvent {
    /// The number of the client.
    pub client: usize,
    /// When it was called, since the start of the test. No two times are the same.
    pub start: Duration,
    /// When it was answered, or for a reader, when it ended or was stopped.
    pub end: Duration,
    /// What was called.
    pub call: JournalCall,
    /// What came back.
    pub answer: JournalAnswer,
}

/// What a client does with a journal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalCall {
    /// Appends this record. No two are the same.
    Append(u64),
    /// Reads from this number to the end of now.
    Read(u64),
    /// Reads from this number, and goes on until it is stopped.
    Follow(u64),
    /// Frees what is before this number.
    Trim(u64),
}

/// What a client hears.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalAnswer {
    /// The number of the record.
    Appended(u64),
    /// The numbers and their records, in the order in which they came.
    Entries(Vec<(u64, u64)>),
    /// Like `Entries`, but then it has failed, for a reason that says nothing about the journal.
    Broken(Vec<(u64, u64)>),
    /// Like `Entries`, but then it was told that the journal begins at this number now.
    Trimmed(Vec<(u64, u64)>, u64),
    /// It is trimmed.
    Done,
    /// It has failed, and nothing has changed.
    NothingDone,
    /// Nobody knows whether it was done. It may be, also later.
    Unknown,
}

/// Checks a journal.
///
/// - Numbers grow, each record has one, and all readers see the same.
/// - A record that was appended before another one was, or by the same client in an earlier call,
///   has the lower number.
/// - Whoever sees a record has seen all before it, from where it began.
/// - Who reads to the end sees all that were there when it began.
/// - Only what is trimmed is missing.
///
/// # Errors
///
/// Tells what is wrong.
pub fn check_journal(events: &[JournalEvent]) -> Result<(), String> {
    // The appends, by their records
    let mut appends = HashMap::new();
    for event in events {
        if let JournalCall::Append(record) = event.call
            && appends.insert(record, event).is_some()
        {
            return Err(format!("the test has appended record {record} twice"));
        }
    }
    // What is known of the numbers, from anybody
    let mut numbers = HashMap::<u64, u64>::new();
    let mut records = BTreeMap::<u64, u64>::new();
    let mut learn = |number: u64, record: u64, event: &JournalEvent| {
        let other = numbers.insert(record, number).filter(|other| *other != number);
        if let Some(other) = other {
            return Err(format!("record {record} has the numbers {other} and {number}: {event:?}"));
        }
        let other = records.insert(number, record).filter(|other| *other != record);
        if let Some(other) = other {
            return Err(format!("number {number} has the records {other} and {record}: {event:?}"));
        }
        match appends.get(&record) {
            None => Err(format!("nobody has appended record {record}: {event:?}")),
            Some(append) if append.answer == JournalAnswer::NothingDone => {
                Err(format!("record {record} is there, but its append says that nothing was done: {event:?}"))
            }
            Some(append) if append.start > event.end => {
                Err(format!("record {record} was read before it was appended: {event:?}"))
            }
            Some(_) => Ok(()),
        }
    };
    for event in events {
        match (&event.call, &event.answer) {
            (JournalCall::Append(record), JournalAnswer::Appended(number)) => learn(*number, *record, event)?,
            (_, JournalAnswer::Entries(entries) | JournalAnswer::Broken(entries))
            | (_, JournalAnswer::Trimmed(entries, _)) => {
                if let Some(pair) = entries.windows(2).find(|pair| pair[0].0 >= pair[1].0) {
                    return Err(format!("the numbers don't grow, {pair:?}: {event:?}"));
                }
                entries.iter().try_for_each(|(number, record)| learn(*number, *record, event))?;
            }
            _ => {}
        }
    }

    // In the order of their numbers, no append starts after one that comes later has ended, and
    // those of a client are in the order of its calls. It goes from the last one to the first
    let mut first_end: Option<&JournalEvent> = None;
    let mut of_client = HashMap::<usize, &JournalEvent>::new();
    for (number, record) in records.iter().rev() {
        let append = appends[record];
        let later = first_end.filter(|later| later.end < append.start);
        let later =
            later.or_else(|| of_client.get(&append.client).copied().filter(|it| it.start < append.start));
        if let Some(later) = later {
            return Err(format!(
                "the later append has the lower number {number}:\n  {later:?}\n  {append:?}"
            ));
        }
        // Also one without an answer: the next one of its client waits until it can't come any more
        of_client.insert(append.client, append);
        // For others, it may have been written at any time after its start
        if matches!(append.answer, JournalAnswer::Appended(_))
            && first_end.is_none_or(|first| append.end < first.end)
        {
            first_end = Some(append);
        }
    }

    for event in events {
        let (from, is_to_end) = match event.call {
            JournalCall::Read(from) => (from, true),
            JournalCall::Follow(from) => (from, false),
            _ => continue,
        };
        let (entries, is_complete, first) = match &event.answer {
            JournalAnswer::Entries(entries) => (entries, is_to_end, None),
            JournalAnswer::Broken(entries) => (entries, false, None),
            JournalAnswer::Trimmed(entries, first) => (entries, false, Some(*first)),
            _ => continue,
        };
        // Whole bundles go, so the start is at most what somebody has asked for
        let trims =
            events.iter().filter(|trim| trim.start < event.end && trim.answer != JournalAnswer::NothingDone);
        let trimmed = trims.filter_map(|trim| match trim.call {
            JournalCall::Trim(before) => Some(before),
            _ => None,
        });
        let trimmed = trimmed.max().unwrap_or(0);
        if let Some(first) = first.filter(|first| *first > trimmed || *first <= from) {
            return Err(format!(
                "it can't begin at {first}, as only what is before {trimmed} was trimmed: {event:?}"
            ));
        }
        if let Some((number, _)) = entries.first().filter(|(number, _)| *number < from) {
            return Err(format!("it begins with {number}, before {from}: {event:?}"));
        }
        let seen: HashSet<_> = entries.iter().map(|(number, _)| *number).collect();
        let (begin, last) = (entries.first().map(|entry| entry.0), entries.last().map(|entry| entry.0));
        for (number, record) in records.range(from..).filter(|(number, _)| !seen.contains(number)) {
            let append = appends[record];
            let was_there = matches!(append.answer, JournalAnswer::Appended(_)) && append.end < event.start;
            let is_expected = last.is_some_and(|last| *number < last) || (is_complete && was_there);
            let is_trimmed = *number < trimmed && begin.is_none_or(|begin| *number < begin);
            if is_expected && !is_trimmed {
                return Err(format!(
                    "number {number} with record {record} is missing:\n  {append:?}\n  {event:?}"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/journal.rs"]
mod tests;
