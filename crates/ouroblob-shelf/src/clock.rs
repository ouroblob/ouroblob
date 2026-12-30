use std::time::SystemTime;
use std::time::UNIX_EPOCH;

/// The time to note in a file. It is only informative.
pub(crate) fn now_ms() -> u64 {
    ms_since_1970(SystemTime::now())
}

pub(crate) fn ms_since_1970(time: SystemTime) -> u64 {
    // A clock before 1970 is wrong anyway
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}
