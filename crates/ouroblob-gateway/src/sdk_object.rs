//! How the SDK says what the gateway knows of buckets and objects.

use ouroblob_sdk::ByteRange;
use ouroblob_sdk::CatalogError;
use ouroblob_sdk::Error;
use ouroblob_sdk::MetaError;
use ouroblob_sdk::PartRef;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectEntry;
use crate::ObjectList;
use crate::ObjectPart;
use crate::Part;
use crate::Range;
use crate::StoreError;
use crate::Upload;
use crate::UploadEntry;

impl From<ouroblob_sdk::Bucket> for Bucket {
    fn from(bucket: ouroblob_sdk::Bucket) -> Self {
        Self { name: bucket.name, created: bucket.created }
    }
}

impl From<ouroblob_sdk::Object> for Object {
    fn from(object: ouroblob_sdk::Object) -> Self {
        let ouroblob_sdk::Object { size, etag, checksum, created, headers, metadata, parts } = object;
        let parts = parts.into_iter().map(ObjectPart::from).collect();
        Self { size, etag, checksum, modified: created, headers, metadata, parts }
    }
}

impl From<PartRef> for ObjectPart {
    fn from(part: PartRef) -> Self {
        let PartRef { number, size, checksum, .. } = part;
        Self { number, size, checksum }
    }
}

impl From<ouroblob_sdk::Part> for Part {
    fn from(part: ouroblob_sdk::Part) -> Self {
        let ouroblob_sdk::Part { number, size, etag, checksum, created } = part;
        Self { number, size, etag, checksum, modified: created }
    }
}

impl From<ouroblob_sdk::ObjectList> for ObjectList {
    fn from(list: ouroblob_sdk::ObjectList) -> Self {
        let entry = |(name, object): (String, ouroblob_sdk::Object)| ObjectEntry {
            name,
            size: object.size,
            etag: object.etag,
            modified: object.created,
        };
        let objects = list.objects.into_iter().map(entry).collect();
        Self { objects, prefixes: list.prefixes, next: list.next }
    }
}

impl From<ouroblob_sdk::UploadEntry> for UploadEntry {
    fn from(entry: ouroblob_sdk::UploadEntry) -> Self {
        Self { name: entry.upload.name, id: entry.upload.id.to_string(), created: entry.created }
    }
}

/// Finds an upload that the client has named. One whose id is none was never there.
pub(crate) fn sdk_upload(upload: &Upload) -> Result<ouroblob_sdk::Upload, StoreError> {
    let Upload { bucket, name, id } = upload.clone();
    Ok(ouroblob_sdk::Upload { bucket, name, id: id.parse().map_err(|_| StoreError::NoUpload)? })
}

pub(crate) fn sdk_condition(condition: Condition) -> ouroblob_sdk::Condition {
    match condition {
        Condition::Absent => ouroblob_sdk::Condition::IfNotExists,
        Condition::Etag(etag) => ouroblob_sdk::Condition::IfMatch(etag),
    }
}

pub(crate) fn sdk_range(range: Range) -> ByteRange {
    match range {
        Range::From(first) => ByteRange::From(first),
        Range::Between(first, last) => ByteRange::Within(first..last.saturating_add(1)),
        Range::Last(length) => ByteRange::Last(length),
    }
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        match error {
            Error::NoSuchObject { .. } => Self::NoObject,
            Error::OutsideRange { .. } => Self::OutsideRange,
            Error::Catalog(error) => match error {
                CatalogError::NoSuchBucket { .. } => Self::NoBucket,
                CatalogError::BucketExists { .. } => Self::BucketExists,
                CatalogError::BucketNotEmpty { .. } => Self::BucketNotEmpty,
                // Only an etag can't be that of nothing
                CatalogError::ConditionFailed { found: None } => Self::NoObject,
                CatalogError::ConditionFailed { .. } => Self::ConditionFailed,
                CatalogError::Conflict => Self::Conflict,
                CatalogError::NoSuchUpload { .. } => Self::NoUpload,
                CatalogError::InvalidPart { .. } => Self::NoPart,
                CatalogError::Meta(MetaError::Unreachable(_)) => Self::Unavailable(error.into()),
                _ => Self::Other(error.into()),
            },
            Error::Cluster(_)
            | Error::NotStored { .. }
            | Error::Unreadable { .. }
            | Error::BucketReplaced { .. } => Self::Unavailable(error.into()),
            _ => Self::Other(error.into()),
        }
    }
}
