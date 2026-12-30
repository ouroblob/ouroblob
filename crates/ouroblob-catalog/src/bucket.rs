//! What is done with buckets.
//!
//! A bucket and its objects are different records, so a bucket is deleted in
//! steps: say so in its record, look for objects, and delete it if the record is
//! still the same. Whoever writes an object looks at the bucket after that, and
//! takes back what the record says. So one of the two always sees the other.

use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::BucketRecord;
use crate::Error;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::Bucket;
use crate::encoding::decode_bucket;
use crate::encoding::decode_upload;
use crate::encoding::encode_bucket;
use crate::key;

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn bucket_create(&self, bucket: &str) -> Result<BucketRecord, Error> {
        let key = key::bucket(bucket)?;
        let replicas = self.store.config_get(BUCKET_REPLICAS).await?.get();
        let record = BucketRecord { id: Uuid::new_v4(), created_ms: now_ms(), replicas };
        let value = encode_bucket(&Bucket { record: record.clone(), deleting: false });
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
            self.store.record_put(&key, encode_bucket(bucket), Some(stored.version)).await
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
            if self.has_any(&key::objects(bucket)?).await? || self.has_uploads(bucket).await? {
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

    /// Fails if there is no such bucket.
    pub(crate) async fn bucket_check(&self, bucket: &str) -> Result<(), Error> {
        for read in [Read::Cached, Read::Fresh] {
            if self.bucket_get(bucket, read).await?.is_some() {
                return Ok(());
            }
        }
        Err(Error::NoSuchBucket { bucket: bucket.to_owned() })
    }

    /// Makes sure that nobody deletes the bucket who didn't see what was just
    /// written into it. Returns false if it is gone already.
    pub(crate) async fn bucket_hold(&self, bucket: &str) -> Result<bool, Error> {
        let key = key::bucket(bucket)?;
        loop {
            let Some((mut found, stored)) = self.bucket_find(&key).await? else {
                return Ok(false);
            };
            if !found.deleting {
                return Ok(true);
            }
            found.deleting = false;
            // Whoever wants to delete it has to begin again then, and sees what was written
            if self.store.record_put(&key, encode_bucket(&found), Some(stored.version)).await?.is_some() {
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
    async fn has_uploads(&self, bucket: &str) -> Result<bool, Error> {
        let mut pages = self.pages(&key::uploads(bucket)?);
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
