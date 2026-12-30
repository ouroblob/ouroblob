use std::time::SystemTime;

pub(crate) use ouroblob_signature::Query;
pub(crate) use ouroblob_signature::decode_path;
pub(crate) use ouroblob_signature::encode_path;
#[cfg(test)]
pub(crate) use ouroblob_signature::encode_query;
pub(crate) use ouroblob_signature::hex;
pub(crate) use ouroblob_signature::parse_basic;
pub(crate) use ouroblob_signature::unhex;
use time::OffsetDateTime;

/// Writes a time as answers in XML have it, such as `2013-05-24T00:00:00.000Z`.
pub fn iso8601(time: SystemTime) -> String {
    let time = OffsetDateTime::from(time);
    let (date, clock) = (time.date(), time.time());
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        date.year(),
        u8::from(date.month()),
        date.day(),
        clock.hour(),
        clock.minute(),
        clock.second(),
        clock.millisecond()
    )
}

#[cfg(test)]
#[path = "tests/encoding.rs"]
mod tests;
