//! What is done with objects.

use std::time::Instant;

use ouroblob_meta::Meta;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Condition;
use crate::Contents;
use crate::Error;
use crate::NewObject;
use crate::ObjectRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::bucket::BucketRef;
use crate::encoding::decode_object;
use crate::encoding::encode_object;
use crate::key;

/// An object as it is in the store.
#[derive(Debug)]
pub(crate) struct FoundObject {
    pub(crate) object: ObjectRecord,
    pub(crate) stored: StoredRecord,
}

/// An object that is made from an upload.
#[derive(Debug)]
pub(crate) struct FirstTry {
    /// The object that the first try to complete the upload has found, if there was one.
    pub(crate) over: Option<Uuid>,
    /// Since when this try says that it completes the upload. Once that is too long ago,
    /// the upload may be cleaned up.
    pub(crate) watch: Stopwatch,
}

/// What has become of an object that was to be written.
#[derive(Debug)]
pub(crate) enum Placed {
    /// It is there, with this version, and has replaced this one.
    There(RecordVersion, Option<Box<FoundObject>>),
    /// Somebody else has written or deleted an object at the same moment. It counts
    /// as if this one had been there just before that.
    Overtaken,
    /// Another object that was made from the same parts of the same upload is there.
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
        key::check_name(name)?;
        let end = Instant::now() + self.patience;
        let owner = object.owner;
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
        let place = async |bucket: BucketRef<'_>| {
            let key = key::object(bucket.id, name)?;
            if owner.as_ref().is_some_and(|owner| owner.as_str() != key) {
                return Err(Error::NoSuchBucket { bucket: bucket.name.to_owned() });
            }
            let placed = self.object_place(bucket, &key, &object, condition, None, end).await?;
            Ok((key, placed))
        };
        let (key, placed) = self.bucket_write(bucket, end, place).await?;
        match placed {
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
        key::check_name(name)?;
        let search = async |bucket: BucketRef<'_>| {
            let key = key::object(bucket.id, name)?;
            self.read(&key, read).await?.map(|value| decode_object(&key, &value)).transpose()
        };
        self.bucket_search(bucket, search).await
    }

    pub(crate) async fn object_delete(
        &self,
        bucket: &str,
        name: &str,
        etag: Option<&str>,
    ) -> Result<Option<ObjectRecord>, Error> {
        key::check_name(name)?;
        let delete = async |bucket: BucketRef<'_>| self.object_delete_in(bucket, name, etag).await;
        self.bucket_search(bucket, delete).await
    }

    async fn object_delete_in(
        &self,
        bucket: BucketRef<'_>,
        name: &str,
        etag: Option<&str>,
    ) -> Result<Option<ObjectRecord>, Error> {
        let key = key::object(bucket.id, name)?;
        let mut current = self.object_find(&key).await?;
        if current.is_none() && etag.is_some() {
            return Err(Error::ConditionFailed { found: None });
        }
        while let Some(found) = current {
            if etag.is_some_and(|etag| etag != found.object.etag) {
                return Err(Error::ConditionFailed { found: Some(found.object.etag) });
            }
            let deleted = self.store.record_delete(&key, found.stored.version).await?;
            current = if deleted { None } else { self.object_find(&key).await? };
            match &current {
                // Our own delete may have done it, and its reply was lost. If only one can be
                // told that it did, then nobody knows which
                None => {
                    self.object_clean(&key, &found.object).await;
                    if !deleted && etag.is_some() {
                        return Err(Error::Conflict);
                    }
                    return Ok(Some(found.object));
                }
                // Only its chunks have moved
                Some(now) if now.object.id == found.object.id => {}
                // Whoever has replaced it may have found this etag too, and only one can
                Some(_) if etag.is_some() => return Err(Error::Conflict),
                // It was replaced, which counts as if it had been deleted before
                Some(_) => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Writes an object if the condition is met and the bucket stays. What it has
    /// replaced is not cleaned up yet.
    ///
    /// Until `end`, it tries again while the store fails, and it can't know then what
    /// its earlier tries have done. So it writes only as long as nobody has changed the
    /// object since the first one, and the condition fails only by what was there
    /// before that. `first` is for an object from an upload.
    pub(crate) async fn object_place(
        &self,
        bucket: BucketRef<'_>,
        key: &str,
        object: &ObjectRecord,
        condition: Condition<'_>,
        first: Option<&FirstTry>,
        end: Instant,
    ) -> Result<Placed, Error> {
        let value = encode_object(object, &[]);
        let id = |found: &Option<FoundObject>| found.as_ref().map(|found| found.object.id);
        let find = async || self.until(end, async || self.object_find(key).await).await;
        // What to say if another process has made an object from the same upload
        let made = |found: &Option<FoundObject>| {
            let upload = object.upload()?;
            let found = &found.as_ref().filter(|found| found.object.upload() == Some(upload))?.object;
            let is_same = found.part_ids().eq(object.part_ids());
            Some(if is_same { Ok(Placed::AlreadyMade) } else { Err(Error::NoSuchUpload { upload }) })
        };
        let mut current = find().await?;
        let placed = loop {
            if let Some(upload) = object.upload() {
                if let Some(made) = made(&current) {
                    return made;
                }
                // Only after reading the object: if the upload is still there now, then
                // no object from it was there and replaced before
                let started = self.until(end, async || self.upload_find(key, upload).await).await?;
                if started.is_none_or(|(started, _)| started.aborted_ms.is_some()) {
                    return Err(Error::NoSuchUpload { upload });
                }
            }
            if first.is_some_and(|first| first.over != id(&current)) {
                break condition.overtaken()?;
            }
            condition.check(current.as_ref())?;
            if first.is_some_and(|first| first.watch.elapsed() >= MAX_WRITE_TIME) {
                return Err(Error::TooSlow);
            }
            let expected = current.as_ref().map(|found| found.stored.version);
            let put = self.store.record_put(key, value.clone(), expected).await;
            if let Ok(Some(version)) = put {
                break Placed::There(version, current.map(Box::new));
            }
            // It may be written all the same, and the reply was lost
            let now = find().await?;
            if let Some(now) = &now
                && now.object.id == object.id
            {
                break Placed::There(now.stored.version, current.map(Box::new));
            }
            if let Some(made) = made(&now) {
                return made;
            }
            match put {
                _ if id(&now) != id(&current) => break condition.overtaken()?,
                // If nothing was there and nothing is, then it was never written, or it
                // was and is deleted already
                Err(error) => {
                    let error = error.into();
                    if now.is_none() || !self.wait(&error, end).await {
                        return Err(error);
                    }
                }
                Ok(_) if now.is_none() => break condition.overtaken()?,
                // Only its chunks have moved
                Ok(_) => {}
            }
            current = now;
        };
        // Also if it was overtaken, as the other one may be taken back
        if self.until(end, async || self.bucket_hold(bucket).await).await? {
            return Ok(placed);
        }
        if let Placed::There(version, _) = placed {
            // Whatever was replaced has come after the bucket was gone, too
            self.store.record_delete(key, version).await?;
        }
        Err(Error::NoSuchBucket { bucket: bucket.name.to_owned() })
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
    /// Returns what has become of an object when somebody else has changed it since the
    /// condition was met.
    fn overtaken(self) -> Result<Placed, Error> {
        if self == Self::None { Ok(Placed::Overtaken) } else { Err(Error::Conflict) }
    }

    pub(crate) fn check(self, current: Option<&FoundObject>) -> Result<(), Error> {
        let found = current.map(|found| &found.object.etag);
        let met = match self {
            Self::None => true,
            Self::IfNotExists => found.is_none(),
            Self::IfMatch(etag) => found.is_some_and(|found| found == etag),
        };
        if met { Ok(()) } else { Err(Error::ConditionFailed { found: found.cloned() }) }
    }
}
