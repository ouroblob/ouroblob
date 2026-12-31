use std::collections::HashMap;
use std::time::Duration;

/// What somebody has heard who watches keys. It is stopped some time after the last change, so
/// that all had time to come.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Watched {
    /// The key, or what the keys start with.
    pub key: String,
    /// Whether it is that of many keys.
    pub is_prefix: bool,
    /// Whether what was there is told first.
    pub with_current: bool,
    /// When it was sure to hear changes, since the start of the test: when `watch` had returned.
    pub since: Duration,
    /// What it has heard, and when.
    pub heard: Vec<(Duration, Heard)>,
}

/// Something that is heard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    /// The key has this version.
    Put(String, i64),
    /// It is gone.
    Delete(String),
    /// All from the first to before the second one are gone.
    DeleteRange(String, String),
    /// All that was there has come.
    Current,
    /// Nobody knows what has changed.
    Missed,
}

/// How a key is at the end of the test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Last {
    /// Its version, or that there is none.
    pub version: Option<i64>,
    /// When the last call that could change it was sent.
    pub changed: Duration,
}

/// Checks what somebody has heard. `keys` has all that were ever written, how each is at the end,
/// and `is_in` tells whether a key is in a range, in the order of the namespace.
///
/// - No key goes back to an older version, unless it was deleted.
/// - Only keys that are watched are told.
/// - Of quick changes some may be left out, but the last one of each key comes, unless there was a
///   `Missed` after it.
/// - What was there at the start comes before `Current`, which comes once, if it was asked for.
///
/// # Errors
///
/// Tells what is wrong.
pub fn check_watch(
    watched: &Watched,
    keys: &HashMap<String, Last>,
    is_in: impl Fn(&str, &str, &str) -> bool,
) -> Result<(), String> {
    let is_watched =
        |key: &str| if watched.is_prefix { key.starts_with(&watched.key) } else { key == watched.key };
    // What the watcher believes: the version of each key, or that it is gone
    let mut believed = HashMap::<&str, Option<i64>>::new();
    let mut highest = HashMap::<&str, i64>::new();
    let mut current = None;
    let mut missed = None;
    for (at, heard) in &watched.heard {
        match heard {
            Heard::Put(key, _) | Heard::Delete(key) if !is_watched(key) => {
                return Err(format!("{key:?} isn't watched, but at {at:?} came {heard:?}"));
            }
            Heard::Put(key, version) => {
                if !keys.contains_key(key) {
                    return Err(format!("nobody has written {key:?}, but at {at:?} came {heard:?}"));
                }
                let before = highest.insert(key, *version).filter(|before| before > version);
                if let Some(before) = before {
                    return Err(format!("{key:?} goes back from {before} at {at:?}: {heard:?}"));
                }
                believed.insert(key, Some(*version));
            }
            Heard::Delete(key) => {
                believed.insert(key, None);
            }
            Heard::DeleteRange(start, end) => {
                for key in keys.keys().filter(|key| is_watched(key) && is_in(key, start, end)) {
                    believed.insert(key, None);
                }
            }
            Heard::Current if watched.with_current && current.is_none() => current = Some(*at),
            Heard::Current => return Err(format!("`Current` at {at:?} wasn't asked for, or came twice")),
            Heard::Missed => missed = Some(*at),
        }
    }
    if watched.with_current && current.is_none() && missed.is_none() {
        return Err("`Current` hasn't come".to_owned());
    }
    for (key, last) in keys.iter().filter(|(key, _)| is_watched(key)) {
        let is_lost = missed.is_some_and(|missed| last.changed < missed);
        let believed = believed.get(key.as_str()).copied();
        // Without what was there, it only knows what has changed since
        let is_known = watched.with_current || watched.since < last.changed || believed.is_some();
        let is_right = match believed {
            Some(believed) => believed == last.version,
            // That there is none needs no telling if it never heard of one
            None => last.version.is_none() && watched.with_current,
        };
        if !is_lost && is_known && !is_right {
            let believed = match believed {
                None => "has heard nothing of it".to_owned(),
                Some(version) => format!("last heard of {version:?}"),
            };
            return Err(format!("{key:?} is {last:?}, but the watcher {believed}"));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/watch.rs"]
mod tests;
