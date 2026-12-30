//! Objects and uploads that are deleted once they are old, by the rules of their bucket.

use crate::Headers;

/// Says which objects and uploads of a bucket are deleted, and when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExpiryRule {
    /// How the user calls it.
    pub id: String,
    /// Whether it does anything.
    pub is_enabled: bool,
    /// What the names must start with.
    pub prefix: String,
    /// The tags that an object must have. It may have others too.
    pub tags: Headers,
    /// An object must have more bytes than this.
    pub larger_than: Option<u64>,
    /// An object must have fewer bytes than this.
    pub smaller_than: Option<u64>,
    /// How many days after it was written an object is deleted.
    pub object_days: Option<u32>,
    /// How many days after it was started an upload is aborted, whatever tags and size it
    /// has.
    pub upload_days: Option<u32>,
    /// Whether the user has put the prefix into a filter. It means the same, but the user
    /// wants to see the rule as it was.
    pub has_filter: bool,
}
