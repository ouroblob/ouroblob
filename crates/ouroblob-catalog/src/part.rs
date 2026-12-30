//! What is done with the parts of uploads.
//!
//! A part that an object may refer to is sealed. If another one is written under
//! its number, its record has both, and the object keeps the one that it was made
//! from.

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Error;
use crate::NewPart;
use crate::PartRecord;
use crate::PartRef;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::Part;
use crate::encoding::PartVersion;
use crate::encoding::decode_part;
use crate::encoding::encode_part;
use crate::key;

impl Part {
    /// Returns the version that an object refers to.
    pub(crate) fn sealed(&self, etag: &str) -> Option<&PartVersion> {
        self.versions.iter().find(|version| version.sealed && version.record.part.etag == etag)
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn part_commit(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        number: u32,
        part: NewPart,
    ) -> Result<(), Error> {
        let object = key::object(bucket, name)?;
        let key = key::part(upload, number)?;
        let new = PartVersion { record: PartRecord { created_ms: now_ms(), part }, sealed: false };
        loop {
            self.upload_find_open(&object, upload).await?;
            let found = self.part_find(&key).await?;
            let expected = found.as_ref().map(|(_, stored)| stored.version);
            let mut versions = found.map(|(part, _)| part.versions).unwrap_or_default();
            if versions.last() == Some(&new) {
                // It was our own write, and its reply was lost
                return Ok(());
            }
            versions.retain(|version| version.sealed);
            versions.push(new.clone());
            let value = encode_part(&Part { object: object.clone(), versions });
            if self.store.record_put(&key, value, expected).await?.is_some() {
                return Ok(());
            }
        }
    }

    pub(crate) async fn part_list(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        start_after: u32,
        limit: usize,
    ) -> Result<Vec<(u32, PartRecord)>, Error> {
        self.upload_find_open(&key::object(bucket, name)?, upload).await?;
        let all = key::parts(upload);
        let start = format!("{all}{:05}", start_after.saturating_add(1));
        let mut parts = Vec::new();
        for StoredRecord { key, value, .. } in
            self.store.record_scan(&start, &key::after(&all), limit).await?
        {
            let last = decode_part(&key, &value)?.versions.pop();
            if let (Some((_, number)), Some(last)) = (key::parse_part(&key), last) {
                parts.push((number, last.record));
            }
        }
        Ok(parts)
    }

    pub(crate) async fn part_get(
        &self,
        upload: Uuid,
        part: &PartRef,
        read: Read,
    ) -> Result<Option<PartRecord>, Error> {
        let key = key::part(upload, part.number)?;
        let Some(value) = self.read(&key, read).await? else {
            return Ok(None);
        };
        Ok(decode_part(&key, &value)?.sealed(&part.etag).map(|version| version.record.clone()))
    }

    /// Makes sure that a part with this etag doesn't change any more.
    pub(crate) async fn part_seal(&self, upload: Uuid, number: u32, etag: &str) -> Result<PartRef, Error> {
        let key = key::part(upload, number)?;
        loop {
            let found = self.part_find(&key).await?;
            let Some((mut part, stored)) = found else { return Err(Error::InvalidPart { number }) };
            let last = part.versions.last_mut().filter(|last| last.record.part.etag == etag);
            let last = last.ok_or(Error::InvalidPart { number })?;
            let sealed = PartRef { number, size: last.record.part.size, etag: etag.to_owned() };
            if last.sealed {
                return Ok(sealed);
            }
            last.sealed = true;
            if self.store.record_put(&key, encode_part(&part), Some(stored.version)).await?.is_some() {
                return Ok(sealed);
            }
        }
    }

    pub(crate) async fn part_find(&self, key: &str) -> Result<Option<(Part, StoredRecord)>, Error> {
        let stored = self.store.record_get(key).await?;
        stored.map(|stored| Ok((decode_part(key, &stored.value)?, stored))).transpose()
    }
}
