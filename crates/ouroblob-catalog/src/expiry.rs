//! Objects and uploads that are deleted once they are old, by the rules of their bucket.

use std::time::Duration;

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::BucketRecord;
use crate::Error;
use crate::Headers;
use crate::ObjectRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::UploadRecord;
use crate::key;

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

/// How long the rules count that were just read.
const RULES_FOR: Duration = Duration::from_secs(10);

/// Returns whether something is so many days old. As in S3, it lasts until the end of a day.
fn is_due(written_ms: u64, days: u32, now_ms: u64) -> bool {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let due = written_ms.saturating_add(u64::from(days) * DAY);
    now_ms >= due.div_ceil(DAY).saturating_mul(DAY)
}

impl BucketRecord {
    /// Returns a rule that says that this object is to be deleted by now, in milliseconds since
    /// 1970, if there is one.
    pub fn object_expiry(&self, name: &str, object: &ObjectRecord, now_ms: u64) -> Option<&ExpiryRule> {
        self.expiry.iter().find(|rule| {
            rule.is_enabled
                && rule.object_days.is_some_and(|days| is_due(object.created_ms, days, now_ms))
                && name.starts_with(&rule.prefix)
                && rule.tags.iter().all(|(key, value)| object.tags.get(key) == Some(value))
                && rule.larger_than.is_none_or(|size| object.size > size)
                && rule.smaller_than.is_none_or(|size| object.size < size)
        })
    }

    /// Returns a rule that says that this upload is to be aborted by now, in milliseconds since
    /// 1970, if there is one.
    pub fn upload_expiry(&self, name: &str, upload: &UploadRecord, now_ms: u64) -> Option<&ExpiryRule> {
        self.expiry.iter().find(|rule| {
            rule.is_enabled
                && rule.upload_days.is_some_and(|days| is_due(upload.created_ms, days, now_ms))
                && name.starts_with(&rule.prefix)
        })
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn object_expire(&self, bucket: &str, name: &str, now_ms: u64) -> Result<bool, Error> {
        key::check_name(name)?;
        let started = Stopwatch::start();
        let Some(bucket) = self.bucket_get(bucket, Read::Fresh).await? else { return Ok(false) };
        let key = key::object(bucket.id, name)?;
        let Some(found) = self.object_find(&key).await? else { return Ok(false) };
        // Only the one that was read, with these tags. If its chunks have moved, the next walk
        // finds it again
        if bucket.object_expiry(name, &found.object, now_ms).is_none() {
            return Ok(false);
        }
        self.upload_end(&key, &found.object).await?;
        // The user may have removed the rule while this machine stood still
        if started.elapsed() >= RULES_FOR || !self.store.record_delete(&key, found.stored.version).await? {
            return Ok(false);
        }
        self.object_clean(&key, &found.object).await;
        Ok(true)
    }

    pub(crate) async fn upload_expire(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        now_ms: u64,
    ) -> Result<bool, Error> {
        key::check_name(name)?;
        let started = Stopwatch::start();
        let Some(found) = self.bucket_get(bucket, Read::Fresh).await? else { return Ok(false) };
        let object = key::object(found.id, name)?;
        let Some((upload_found, _)) = self.upload_find_going(&object, upload).await? else {
            return Ok(false);
        };
        if found.upload_expiry(name, &upload_found.record, now_ms).is_none() {
            return Ok(false);
        }
        let abort = self.upload_abort_while(bucket, name, upload, || started.elapsed() < RULES_FOR);
        match abort.await {
            Ok(()) => Ok(true),
            // The user may have removed the rule while this machine stood still
            Err(Error::TooSlow) => Ok(false),
            // Its object was written, or somebody else has aborted it
            Err(Error::NoSuchUpload { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "tests/expiry.rs"]
pub(crate) mod tests;
