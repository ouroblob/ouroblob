//! What is done with objects.

use std::hash::BuildHasher;
use std::hash::RandomState;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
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
use crate::Headers;
use crate::NewObject;
use crate::ObjectRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::bucket::BucketRef;
use crate::encoding::decode_object;
use crate::encoding::encode_object;
use crate::key;

/// How many ids a record keeps of the objects before it.
const MAX_REPLACED: usize = 8;
/// How often to write or delete again what others have overtaken.
const TRIES: u32 = 8;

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
}

/// What has become of an object that was to be written.
#[derive(Debug)]
pub(crate) enum Placed {
    /// It is there, with this version, and has replaced this one.
    There(RecordVersion, Option<Box<FoundObject>>),
    /// It was there, but somebody else has replaced it since.
    Overtaken,
    /// Another object that was made from the same parts of the same upload is there, with this id.
    AlreadyMade(Uuid),
}

impl ObjectRecord {
    /// Returns the upload that the object was made from, if there is one.
    pub(crate) fn upload(&self) -> Option<Uuid> {
        match &self.contents {
            Contents::Chunks(_) => None,
            Contents::Parts { upload, .. } => Some(*upload),
        }
    }

    /// Whether nothing with the id `new`, nor from the upload, was there since the object
    /// `before` was. If not, it may still be so.
    pub(crate) fn is_right_after(&self, before: Option<Uuid>, new: Option<Uuid>) -> bool {
        before.is_some_and(|before| self.replaced.contains(&before))
            && !new.is_some_and(|new| self.replaced.contains(&new))
    }
}

/// Waits a moment before something is tried again that others have overtaken. Fails if that
/// was too often.
async fn give_way(tries: &mut u32, end: Instant) -> Result<(), Error> {
    *tries += 1;
    if *tries >= TRIES || Instant::now() >= end {
        return Err(Error::Busy);
    }
    // Not the global one of the crate, which the simulator can't repeat
    let mut random = fastrand::Rng::with_seed(RandomState::new().hash_one(()));
    sleep(Duration::from_micros(random.u64(..1000 << *tries))).await;
    Ok(())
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
        let (owner, started) = (object.owner, object.started);
        let object = ObjectRecord {
            id: Uuid::new_v4(),
            created_ms: now_ms(),
            size: object.size,
            etag: object.etag,
            checksum: object.checksum,
            headers: object.headers,
            metadata: object.metadata,
            tags: object.tags,
            tagged: None,
            contents: Contents::Chunks(object.chunks),
            replaced: Vec::new(),
        };
        let place = async |bucket: BucketRef<'_>| {
            let key = key::object(bucket.id, name)?;
            if owner.as_ref().is_some_and(|owner| owner.as_str() != key) {
                return Err(Error::NoSuchBucket { bucket: bucket.name.to_owned() });
            }
            let placed = self.object_place(bucket, &key, &object, condition, None, (started, end)).await?;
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
        let (end, mut tries) = (Instant::now() + self.patience, 0);
        let mut current = self.object_find(&key).await?;
        if current.is_none() && etag.is_some() {
            return Err(Error::ConditionFailed { found: None });
        }
        while let Some(found) = current {
            if etag.is_some_and(|etag| etag != found.object.etag) {
                return Err(Error::ConditionFailed { found: Some(found.object.etag) });
            }
            self.upload_end(&key, &found.object).await?;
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
                // It was only replaced, and still has to go
                Some(now) if now.object.replaced.contains(&found.object.id) => {
                    give_way(&mut tries, end).await?;
                    current = self.object_find(&key).await?;
                }
                // There was a moment without any object, whoever has deleted it
                Some(now) if now.object.replaced.len() < MAX_REPLACED => return Ok(None),
                Some(_) => return Err(Error::Busy),
            }
        }
        Ok(None)
    }

    pub(crate) async fn object_tag(&self, bucket: &str, name: &str, tags: Headers) -> Result<bool, Error> {
        key::check_name(name)?;
        let (end, change) = (Instant::now() + self.patience, Uuid::new_v4());
        let tag = async |bucket: BucketRef<'_>| {
            let key = key::object(bucket.id, name)?;
            let find = async || self.until(end, async || self.object_find(&key).await).await;
            let Some(mut current) = find().await? else { return Ok(None) };
            loop {
                let before = (current.object.id, current.object.tagged);
                let object =
                    ObjectRecord { tags: tags.clone(), tagged: Some(change), ..current.object.clone() };
                let version = Some(current.stored.version);
                let put =
                    self.store.record_put(&key, encode_object(&object, &current.stored.value), version).await;
                if matches!(put, Ok(Some(_))) {
                    return Ok(Some(()));
                }
                // It may be written all the same, and the reply was lost. If the object is gone, then
                // nobody can tell: the tags may have been why it had to go
                let now = find().await?.ok_or(Error::Busy)?;
                if (now.object.id, now.object.tagged) != before {
                    return Ok(Some(()));
                }
                if let Err(error) = put {
                    let error = error.into();
                    if !self.wait(&error, end).await {
                        return Err(error);
                    }
                }
                // Only its chunks have moved, or nothing was written
                current = now;
            }
        };
        Ok(self.bucket_search(bucket, tag).await?.is_some())
    }

    /// Writes an object if the condition is met and the bucket stays. What it has
    /// replaced is not cleaned up yet.
    ///
    /// Until `end`, it tries again while the store fails, and it can't know then what
    /// its earlier tries have done. With a condition, it writes only as long as nobody has
    /// changed the object since the first one, and the condition fails only by what was there
    /// before that. Without one, it also writes over what has overtaken it, but only if no
    /// answer was lost and the record there says that this one was never there: the client of
    /// the store may have sent it twice. `first` is for an object from an upload. Once `started`
    /// is too long ago, its chunks may be deleted, or its upload cleaned up.
    pub(crate) async fn object_place(
        &self,
        bucket: BucketRef<'_>,
        key: &str,
        object: &ObjectRecord,
        condition: Condition<'_>,
        first: Option<&FirstTry>,
        (started, end): (Option<Stopwatch>, Instant),
    ) -> Result<Placed, Error> {
        // Whether the answer to a write was lost. Then it is never written over anything newer
        let (mut tries, mut is_lost) = (0, false);
        let id = |found: &Option<FoundObject>| found.as_ref().map(|found| found.object.id);
        let find = async || self.until(end, async || self.object_find(key).await).await;
        // What to say if another process has made an object from the same upload
        let made = |found: &Option<FoundObject>| {
            let upload = object.upload()?;
            let found = &found.as_ref().filter(|found| found.object.upload() == Some(upload))?.object;
            let is_same = found.part_ids().eq(object.part_ids());
            Some(if is_same {
                Ok(Placed::AlreadyMade(found.id))
            } else {
                Err(Error::NoSuchUpload { upload })
            })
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
            if let Some(FirstTry { over }) = first
                && *over != id(&current)
                && !(condition == Condition::None
                    && current.as_ref().is_some_and(|now| now.object.is_right_after(*over, object.upload())))
            {
                return Err(condition.unsure());
            }
            condition.check(current.as_ref())?;
            if let Some(current) = &current {
                self.until(end, async || self.upload_end(key, &current.object).await).await?;
            }
            if started.is_some_and(|started| started.elapsed() >= MAX_WRITE_TIME) {
                return Err(Error::TooSlow);
            }
            let expected = current.as_ref().map(|found| found.stored.version);
            let before = current.iter().flat_map(|FoundObject { object, .. }| {
                [Some(object.id), object.upload()]
                    .into_iter()
                    .flatten()
                    .chain(object.replaced.iter().copied())
            });
            let object = ObjectRecord { replaced: before.take(MAX_REPLACED).collect(), ..object.clone() };
            let put = self.store.record_put(key, encode_object(&object, &[]), expected).await;
            if let Ok(Some(version)) = put {
                break Placed::There(version, current.map(Box::new));
            }
            is_lost |= put.is_err();
            // It may be written all the same, and the reply was lost
            let now = find().await?;
            if let Some(now) = &now
                && now.object.id == object.id
            {
                break Placed::There(now.stored.version, current.map(Box::new));
            }
            if now.as_ref().is_some_and(|now| now.object.replaced.contains(&object.id)) {
                break Placed::Overtaken;
            }
            if let Some(made) = made(&now) {
                return made;
            }
            match put {
                _ if id(&now) != id(&current) => {
                    let is_sure = now
                        .as_ref()
                        .is_some_and(|now| now.object.is_right_after(id(&current), object.upload()));
                    if condition != Condition::None || is_lost || !is_sure {
                        return Err(condition.unsure());
                    }
                    give_way(&mut tries, end).await?;
                    current = find().await?;
                    continue;
                }
                // If nothing was there and nothing is, then it was never written, or it
                // was and is deleted already
                Err(error) => {
                    let error = error.into();
                    if now.is_none() || !self.wait(&error, end).await {
                        return Err(error);
                    }
                }
                Ok(_) if now.is_none() => return Err(condition.unsure()),
                // Only its chunks have moved
                Ok(_) => {}
            }
            current = now;
        };
        // Also if it was replaced, as the other one may be taken back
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
    /// Returns what to say if somebody else has changed the object since the condition was
    /// met, and nobody can tell whether the write was done before that.
    pub(crate) fn unsure(self) -> Error {
        if self == Self::None { Error::Busy } else { Error::Conflict }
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
