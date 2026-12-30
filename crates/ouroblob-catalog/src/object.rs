//! What is done with objects.

use ouroblob_meta::Meta;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Condition;
use crate::Contents;
use crate::Error;
use crate::NewObject;
use crate::ObjectRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::decode_object;
use crate::encoding::encode_object;
use crate::key;

/// An object as it is in the store.
#[derive(Debug)]
pub(crate) struct FoundObject {
    pub(crate) object: ObjectRecord,
    pub(crate) stored: StoredRecord,
}

/// What has become of an object that was to be written.
#[derive(Debug)]
pub(crate) enum Placed {
    /// It is there, with this version, and has replaced this one.
    There(RecordVersion, Option<Box<FoundObject>>),
    /// Somebody else has written or deleted an object at the same moment. It counts
    /// as if this one had been there just before that.
    Overtaken,
    /// Another object that was made from the same upload is there.
    AlreadyMade,
}

impl ObjectRecord {
    /// Returns the upload that the object was made from, if there is one.
    pub(crate) fn upload(&self) -> Option<Uuid> {
        match &self.contents {
            Contents::Chunks(_) => None,
            Contents::Parts { upload, .. } => Some(*upload),
        }
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn object_commit(
        &self,
        bucket: &str,
        name: &str,
        object: NewObject,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        let key = key::object(bucket, name)?;
        self.bucket_check(bucket).await?;
        let object = ObjectRecord {
            id: Uuid::new_v4(),
            created_ms: now_ms(),
            size: object.size,
            etag: object.etag,
            checksum: object.checksum,
            headers: object.headers,
            metadata: object.metadata,
            contents: Contents::Chunks(object.chunks),
        };
        match self.object_place(bucket, &key, &object, condition).await? {
            Placed::There(_, Some(replaced)) => {
                self.object_clean(&key, &replaced.object).await;
                Ok(Some(replaced.object))
            }
            _ => Ok(None),
        }
    }

    pub(crate) async fn object_get(
        &self,
        bucket: &str,
        name: &str,
        read: Read,
    ) -> Result<Option<ObjectRecord>, Error> {
        let key = key::object(bucket, name)?;
        self.read(&key, read).await?.map(|value| decode_object(&key, &value)).transpose()
    }

    pub(crate) async fn object_delete(
        &self,
        bucket: &str,
        name: &str,
        etag: Option<&str>,
    ) -> Result<Option<ObjectRecord>, Error> {
        let key = key::object(bucket, name)?;
        let mut current = self.object_find(&key).await?;
        while let Some(found) = current {
            if etag.is_some_and(|etag| etag != found.object.etag) {
                return Err(Error::ConditionFailed { found: Some(found.object.etag) });
            }
            let deleted = self.store.record_delete(&key, found.stored.version).await?;
            current = if deleted { None } else { self.object_find(&key).await? };
            match &current {
                // Our own delete may have done it, and its reply was lost
                None => {
                    self.object_clean(&key, &found.object).await;
                    return Ok(Some(found.object));
                }
                // Only its chunks have moved
                Some(now) if now.object.id == found.object.id => {}
                // It was replaced, which counts as if it had been deleted before
                Some(_) => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Writes an object if the condition is met and the bucket stays. What it has
    /// replaced is not cleaned up yet.
    ///
    /// It never writes the object a second time where the first one may have been
    /// replaced already, since its chunks may be deleted by then. So a condition can
    /// be reported as not met if the object was there for a moment, was replaced,
    /// and the reply to its write was lost.
    pub(crate) async fn object_place(
        &self,
        bucket: &str,
        key: &str,
        object: &ObjectRecord,
        condition: Condition<'_>,
    ) -> Result<Placed, Error> {
        let value = encode_object(object);
        let mut current = self.object_find(key).await?;
        let placed = loop {
            if let Some(upload) = object.upload() {
                if current.as_ref().is_some_and(|found| found.object.upload() == Some(upload)) {
                    return Ok(Placed::AlreadyMade);
                }
                // Only after reading the object: if the upload is still there now, then
                // no object from it was there and replaced before
                if self.upload_find(key, upload).await?.is_none() {
                    return Err(Error::NoSuchUpload { upload });
                }
            }
            condition.check(current.as_ref())?;
            let expected = current.as_ref().map(|found| found.stored.version);
            if let Some(version) = self.store.record_put(key, value.clone(), expected).await? {
                break Placed::There(version, current.map(Box::new));
            }
            let now = self.object_find(key).await?;
            let id = |found: &FoundObject| found.object.id;
            match now {
                // It was our own write, and its reply was lost
                Some(now) if id(&now) == object.id => {
                    break Placed::There(now.stored.version, current.map(Box::new));
                }
                // Only its chunks have moved
                Some(now) if current.as_ref().map(id) == Some(id(&now)) => current = Some(now),
                Some(now) if object.upload().is_some() && now.object.upload() == object.upload() => {
                    return Ok(Placed::AlreadyMade);
                }
                _ if condition == Condition::None => break Placed::Overtaken,
                now => return Err(Error::ConditionFailed { found: now.map(|now| now.object.etag) }),
            }
        };
        // Also if it was overtaken, as the other one may be taken back
        if self.bucket_hold(bucket).await? {
            return Ok(placed);
        }
        if let Placed::There(version, _) = placed {
            // Whatever was replaced has come after the bucket was gone, too
            self.store.record_delete(key, version).await?;
        }
        Err(Error::NoSuchBucket { bucket: bucket.to_owned() })
    }

    pub(crate) async fn object_find(&self, key: &str) -> Result<Option<FoundObject>, Error> {
        let stored = self.store.record_get(key).await?;
        let found =
            |stored: StoredRecord| Ok(FoundObject { object: decode_object(key, &stored.value)?, stored });
        stored.map(found).transpose()
    }

    /// Deletes the parts of an object that is gone.
    pub(crate) async fn object_clean(&self, key: &str, gone: &ObjectRecord) {
        if let Some(upload) = gone.upload() {
            // The object is gone all the same, and `part_clean` finds what is left
            _ = self.upload_clean(key, upload).await;
        }
    }
}

impl Condition<'_> {
    fn check(self, current: Option<&FoundObject>) -> Result<(), Error> {
        let found = current.map(|found| &found.object.etag);
        let met = match self {
            Self::None => true,
            Self::IfNotExists => found.is_none(),
            Self::IfMatch(etag) => found.is_some_and(|found| found == etag),
        };
        if met { Ok(()) } else { Err(Error::ConditionFailed { found: found.cloned() }) }
    }
}
