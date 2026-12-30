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
