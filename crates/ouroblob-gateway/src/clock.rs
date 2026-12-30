use std::time::SystemTime;

use time::Date;
use time::OffsetDateTime;
use time::Time;
use time::UtcOffset;

/// Reads a time as signatures have it, such as `20130524T000000Z`.
pub(crate) fn parse_basic(text: &str) -> Option<SystemTime> {
    let (date, time) = text.strip_suffix('Z')?.split_once('T')?;
    let is_number =
        |text: &str, length| text.len() == length && text.bytes().all(|byte| byte.is_ascii_digit());
    if !is_number(date, 8) || !is_number(time, 6) {
        return None;
    }
    let month = date[4..6].parse::<u8>().ok()?.try_into().ok()?;
    let date = Date::from_calendar_date(date[..4].parse().ok()?, month, date[6..].parse().ok()?).ok()?;
    let part = |at: usize| time[at..at + 2].parse().ok();
    let time = Time::from_hms(part(0)?, part(2)?, part(4)?).ok()?;
    Some(OffsetDateTime::new_in_offset(date, time, UtcOffset::UTC).into())
}

/// Writes a time as answers in XML have it, such as `2013-05-24T00:00:00.000Z`.
pub(crate) fn iso8601(time: SystemTime) -> String {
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
#[path = "tests/clock.rs"]
mod tests;
