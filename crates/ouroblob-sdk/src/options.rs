use std::ops::Range;

use ouroblob_catalog::Headers;

/// What to store with an object, and when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriterOptions {
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What must be true at the moment when the object starts to exist.
    pub condition: Option<Condition>,
}

/// What must be true of the object that a new one replaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    /// There is none.
    IfNotExists,
    /// It has this etag.
    IfMatch(String),
}

impl Condition {
    /// Says it as the catalog wants it.
    pub(crate) fn of(condition: Option<&Self>) -> ouroblob_catalog::Condition<'_> {
        match condition {
            None => ouroblob_catalog::Condition::None,
            Some(Self::IfNotExists) => ouroblob_catalog::Condition::IfNotExists,
            Some(Self::IfMatch(etag)) => ouroblob_catalog::Condition::IfMatch(etag),
        }
    }
}

/// What to read of an object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaderOptions {
    /// The bytes, or all if it is not set.
    pub range: Option<ByteRange>,
}

/// Some bytes of an object, which can end before the range does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteRange {
    /// From this one to the end.
    From(u64),
    /// From the first number to before the second one.
    Within(Range<u64>),
    /// So many at the end.
    Last(u64),
}

impl ByteRange {
    /// Returns which bytes of an object of `size` it means, if there are any.
    pub fn resolve(&self, size: u64) -> Option<Range<u64>> {
        let range = match self {
            Self::From(start) => *start..size,
            Self::Within(range) => range.start..range.end.min(size),
            Self::Last(length) => size.saturating_sub(*length)..size,
        };
        (!range.is_empty()).then_some(range)
    }
}

/// What an object gets that is uploaded in parts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UploadOptions {
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
}
