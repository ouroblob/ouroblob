use std::fmt;
use std::time::SystemTime;

use percent_encoding::AsciiSet;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::percent_decode_str;
use percent_encoding::utf8_percent_encode;
use time::Date;
use time::OffsetDateTime;
use time::Time;
use time::UtcOffset;

/// What is encoded in the parts of a query.
const IN_QUERY: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');
/// What is encoded in a path or the name of an object.
const IN_PATH: &AsciiSet = &IN_QUERY.remove(b'/');

/// Encodes a name or a value of a query.
pub fn encode_query(text: &str) -> String {
    utf8_percent_encode(text, IN_QUERY).to_string()
}

/// Encodes a path, but not its slashes.
pub fn encode_path(path: &str) -> String {
    utf8_percent_encode(path, IN_PATH).to_string()
}

/// Decodes a path, if it is UTF-8 then.
pub fn decode_path(path: &str) -> Option<String> {
    Some(percent_decode_str(path).decode_utf8().ok()?.into_owned())
}

/// The names and values of a query, decoded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Query(Vec<(String, String)>);

impl Query {
    /// Reads a query, if it is UTF-8 once it is decoded.
    pub fn parse(query: &str) -> Option<Self> {
        let decode = |text: &str| decode_path(&text.replace('+', " "));
        let pairs = query.split('&').filter(|pair| !pair.is_empty()).map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            Some((decode(name)?, decode(value)?))
        });
        Some(Self(pairs.collect::<Option<_>>()?))
    }

    /// Returns the first value with that name.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.iter().find(|(found, _)| *found == name).map(|(_, value)| value)
    }

    /// Whether there is a value with that name.
    pub fn has(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Takes out those with names that are wanted.
    pub fn take_all(&mut self, is_wanted: impl Fn(&str) -> bool) -> Vec<(String, String)> {
        self.0.extract_if(.., |(name, _)| is_wanted(name)).collect()
    }

    /// Goes through the names and values.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value.as_str()))
    }
}

impl<'a> FromIterator<(&'a str, &'a str)> for Query {
    fn from_iter<T: IntoIterator<Item = (&'a str, &'a str)>>(pairs: T) -> Self {
        Self(pairs.into_iter().map(|(name, value)| (name.to_owned(), value.to_owned())).collect())
    }
}

/// Writes it encoded, as in a URL.
impl fmt::Display for Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (name, value)) in self.iter().enumerate() {
            let and = if index > 0 { "&" } else { "" };
            write!(f, "{and}{}={}", encode_query(name), encode_query(value))?;
        }
        Ok(())
    }
}

/// Writes bytes as hex digits in lower case.
pub fn hex(bytes: impl AsRef<[u8]>) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let digits = bytes.as_ref().iter().flat_map(|byte| [byte >> 4, byte & 15]);
    digits.map(|digit| char::from(DIGITS[usize::from(digit)])).collect()
}

/// Reads exactly `N` bytes that are written as hex digits.
pub fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits: Vec<_> = text.chars().map(|digit| digit.to_digit(16)).collect::<Option<_>>()?;
    let bytes: Vec<_> =
        digits.chunks(2).map(|pair| Some((pair[0] << 4 | pair.get(1)?) as u8)).collect::<Option<_>>()?;
    bytes.try_into().ok()
}

/// Reads a time as signatures have it, such as `20130524T000000Z`.
pub fn parse_basic(text: &str) -> Option<SystemTime> {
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

/// Writes a time as signatures have it.
pub fn basic(time: SystemTime) -> String {
    let time = OffsetDateTime::from(time);
    let (date, clock) = (time.date(), time.time());
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        date.year(),
        u8::from(date.month()),
        date.day(),
        clock.hour(),
        clock.minute(),
        clock.second()
    )
}

#[cfg(test)]
#[path = "tests/encoding.rs"]
mod tests;
