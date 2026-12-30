use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use hyper::HeaderMap;

use crate::Object;

/// What the conditions of a request to read an object say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Read,
    /// The client has it already.
    NotModified,
    Failed,
}

/// Compares an object with the conditions in headers. Those start with `prefix`, such as
/// for the source of a copy.
pub(crate) fn check(headers: &HeaderMap, prefix: &str, object: &Object) -> Verdict {
    let get = |name: &str| headers.get(format!("{prefix}{name}")).and_then(|value| value.to_str().ok());
    // A date that can't be read counts for nothing
    let is_modified_since = |name| {
        let date = httpdate::parse_http_date(get(name)?).ok()?;
        // The object has parts of a second, and the date has none
        Some(seconds(object.modified) > seconds(date))
    };
    // What an etag says is more exact than a date
    let is_unwanted = match get("if-match") {
        Some(etags) => !matches(etags, &object.etag),
        None => is_modified_since("if-unmodified-since") == Some(true),
    };
    if is_unwanted {
        return Verdict::Failed;
    }
    let is_known = match get("if-none-match") {
        Some(etags) => matches(etags, &object.etag),
        None => is_modified_since("if-modified-since") == Some(false),
    };
    if is_known { Verdict::NotModified } else { Verdict::Read }
}

/// Whether a range may be read, as the client has another part of the same object. If
/// not, it gets the whole object.
pub(crate) fn allows_range(headers: &HeaderMap, object: &Object) -> bool {
    let Some(state) = headers.get("if-range").and_then(|value| value.to_str().ok()) else { return true };
    match httpdate::parse_http_date(state) {
        Ok(date) => seconds(object.modified) == seconds(date),
        Err(_) => matches(state, &object.etag),
    }
}

/// Whether an etag is in a list of them.
fn matches(etags: &str, etag: &str) -> bool {
    etags
        .split(',')
        .map(str::trim)
        .any(|found| found == "*" || found.strip_prefix("W/").unwrap_or(found).trim_matches('"') == etag)
}

fn seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

#[cfg(test)]
#[path = "tests/conditions.rs"]
mod tests;
