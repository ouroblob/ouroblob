//! What is done with buckets.
//!
//! A bucket and its objects are different records, so a bucket is deleted in
//! steps: say so in its record, look for objects, and delete it if the record is
//! still the same. Whoever writes an object looks at the bucket after that, and
//! takes back what the record says. So one of the two always sees the other.

use std::time::Instant;

use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::BucketChange;
use crate::BucketRecord;
use crate::Error;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::Bucket;
use crate::encoding::decode_bucket;
use crate::encoding::decode_upload;
use crate::encoding::encode_bucket;
use crate::key;

/// A bucket that was there a moment ago.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BucketRef<'a> {
    pub(crate) name: &'a str,
    /// Another bucket that gets this name later has another one.
    pub(crate) id: Uuid,
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn bucket_create(&self, bucket: &str) -> Result<BucketRecord, Error> {
        let key = key::bucket(bucket)?;
        let replicas = self.store.config_get(BUCKET_REPLICAS).await?.get();
        let (id, created_ms) = (Uuid::new_v4(), now_ms());
        let record = BucketRecord { id, created_ms, replicas, cors: Vec::new(), expiry: Vec::new() };
        let new = Bucket { record: record.clone(), deleting: false, cors_change: None, expiry_change: None };
        let value = encode_bucket(&new, &[]);
        if self.store.record_put(&key, value, None).await?.is_some() {
            return Ok(record);
        }
        // Our own write may have done it, and its reply was lost
        match self.bucket_find(&key).await? {
            Some((found, _)) if found.record.id == record.id => Ok(record),
            _ => Err(Error::BucketExists { bucket: bucket.to_owned() }),
        }
    }

    pub(crate) async fn bucket_get(&self, bucket: &str, read: Read) -> Result<Option<BucketRecord>, Error> {
        let key = key::bucket(bucket)?;
        let value = self.read(&key, read).await?;
        value.map(|value| Ok(decode_bucket(&key, &value)?.record)).transpose()
    }

    pub(crate) async fn bucket_list(&self) -> Result<Vec<(String, BucketRecord)>, Error> {
        let mut pages = self.pages(key::BUCKETS);
        let mut buckets = Vec::new();
        while let Some(page) = pages.next().await? {
            for StoredRecord { key, value, .. } in &page {
                let name = key[key::BUCKETS.len()..].to_owned();
                buckets.push((name, decode_bucket(key, value)?.record));
            }
        }
        Ok(buckets)
    }

    pub(crate) async fn bucket_delete(&self, bucket: &str) -> Result<(), Error> {
        let key = key::bucket(bucket)?;
        let put = async |bucket: &Bucket, stored: &StoredRecord| {
            self.store.record_put(&key, encode_bucket(bucket, &stored.value), Some(stored.version)).await
        };
        loop {
            let Some((mut found, stored)) = self.bucket_find(&key).await? else {
                return Err(Error::NoSuchBucket { bucket: bucket.to_owned() });
            };
            if !found.deleting {
                found.deleting = true;
                put(&found, &stored).await?;
                // Read it again, whoever has written it
                continue;
            }
            let this = BucketRef { name: bucket, id: found.record.id };
            if self.has_any(&key::objects(this.id)).await? || self.has_uploads(this).await? {
                found.deleting = false;
                put(&found, &stored).await?;
                return Err(Error::BucketNotEmpty { bucket: bucket.to_owned() });
            }
            if self.store.record_delete(&key, stored.version).await? {
                return Ok(());
            }
            match self.bucket_find(&key).await? {
                // Something was written into it, or another one looked at it too
                Some((now, _)) if now.record.id == found.record.id => {}
                // It is gone: our own delete may have done it, and its reply was lost
                _ => return Ok(()),
            }
        }
    }

    pub(crate) async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), Error> {
        let key = key::bucket(bucket)?;
        let (end, id) = (Instant::now() + self.patience, Uuid::new_v4());
        let find = async || self.until(end, async || self.bucket_find(&key).await).await;
        let last = |found: &Bucket| match change {
            BucketChange::Cors(_) => (found.record.id, found.cors_change),
            BucketChange::Expiry(_) => (found.record.id, found.expiry_change),
        };
        let found = find().await?;
        let (mut found, mut stored) =
            found.ok_or_else(|| Error::NoSuchBucket { bucket: bucket.to_owned() })?;
        loop {
            let before = last(&found);
            match &change {
                BucketChange::Cors(rules) => {
                    found.record.cors = rules.clone();
                    found.cors_change = Some(id);
                }
                BucketChange::Expiry(rules) => {
                    found.record.expiry = rules.clone();
                    found.expiry_change = Some(id);
                }
            }
            let put =
                self.store.record_put(&key, encode_bucket(&found, &stored.value), Some(stored.version)).await;
            if matches!(put, Ok(Some(_))) {
                return Ok(());
            }
            // It may be written all the same, and the reply was lost
            let Some(now) = find().await? else { return Ok(()) };
            if last(&now.0) != before {
                return Ok(());
            }
            if let Err(error) = put {
                let error = error.into();
                if !self.wait(&error, end).await {
                    return Err(error);
                }
            }
            // Only something else of the bucket has changed, or nothing was written
            (found, stored) = now;
        }
    }

    /// Finds the bucket with this name. One that this process remembers may be gone
    /// already, but if there is none, then it has asked the store.
    pub(crate) async fn bucket_ref<'a>(
        &self,
        name: &'a str,
        read: Read,
    ) -> Result<Option<BucketRef<'a>>, Error> {
        let mut found = self.bucket_get(name, read).await?;
        if found.is_none() && read == Read::Cached {
            found = self.bucket_get(name, Read::Fresh).await?;
        }
        Ok(found.map(|found| BucketRef { name, id: found.id }))
    }

    /// Like [`Self::bucket_ref`], but fails if there is none.
    pub(crate) async fn bucket_known<'a>(&self, name: &'a str) -> Result<BucketRef<'a>, Error> {
        let found = self.bucket_ref(name, Read::Cached).await?;
        found.ok_or_else(|| Error::NoSuchBucket { bucket: name.to_owned() })
    }

    /// Writes something into the bucket that this process remembers. If that says that the
    /// bucket is gone, then it writes into the one that there is now, if there is one.
    pub(crate) async fn bucket_write<T>(
        &self,
        name: &str,
        end: Instant,
        write: impl AsyncFn(BucketRef<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let known = self.until(end, async || self.bucket_known(name).await).await?;
        let gone = match write(known).await {
            Err(gone @ Error::NoSuchBucket { .. }) => gone,
            result => return result,
        };
        self.store.record_forget(&key::bucket(name)?);
        let now = self.until(end, async || self.bucket_known(name).await).await?;
        if now.id == known.id { Err(gone) } else { write(now).await }
    }

    /// Looks for something in the bucket that this process remembers, and if it isn't
    /// there, in the one that there is now, if that is another one.
    pub(crate) async fn bucket_search<T>(
        &self,
        name: &str,
        search: impl AsyncFn(BucketRef<'_>) -> Result<Option<T>, Error>,
    ) -> Result<Option<T>, Error> {
        let Some(known) = self.bucket_ref(name, Read::Cached).await? else { return Ok(None) };
        if let Some(found) = search(known).await? {
            return Ok(Some(found));
        }
        match self.bucket_ref(name, Read::Fresh).await? {
            Some(now) if now.id != known.id => search(now).await,
            _ => Ok(None),
        }
    }

    /// Makes sure that nobody deletes the bucket who didn't see what was just
    /// written into it. Returns false if it is gone already.
    pub(crate) async fn bucket_hold(&self, bucket: BucketRef<'_>) -> Result<bool, Error> {
        let key = key::bucket(bucket.name)?;
        loop {
            let found = self.bucket_find(&key).await?;
            let Some((mut found, stored)) = found.filter(|(found, _)| found.record.id == bucket.id) else {
                return Ok(false);
            };
            if !found.deleting {
                return Ok(true);
            }
            found.deleting = false;
            // Whoever wants to delete it has to begin again then, and sees what was written
            if self
                .store
                .record_put(&key, encode_bucket(&found, &stored.value), Some(stored.version))
                .await?
                .is_some()
            {
                return Ok(true);
            }
        }
    }

    async fn bucket_find(&self, key: &str) -> Result<Option<(Bucket, StoredRecord)>, Error> {
        let stored = self.store.record_get(key).await?;
        stored.map(|stored| Ok((decode_bucket(key, &stored.value)?, stored))).transpose()
    }

    /// Returns whether there is a record whose key starts with `prefix`.
    async fn has_any(&self, prefix: &str) -> Result<bool, Error> {
        Ok(!self.store.record_scan(prefix, &key::after(prefix), 1).await?.is_empty())
    }

    /// Returns whether the bucket has uploads that aren't aborted.
    async fn has_uploads(&self, bucket: BucketRef<'_>) -> Result<bool, Error> {
        let mut pages = self.pages(&key::uploads(bucket.id));
        while let Some(page) = pages.next().await? {
            for stored in &page {
                if decode_upload(&stored.key, &stored.value)?.aborted_ms.is_none() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}
