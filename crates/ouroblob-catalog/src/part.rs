//! What is done with the parts of uploads.
//!
//! A part that an object may refer to is sealed. If another one is written under
//! its number, its record has both, and the object keeps the one that it was made
//! from.

use std::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Uuid;

use crate::Contents;
use crate::Error;
use crate::Guards;
use crate::NewPart;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::PartRef;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::Part;
use crate::encoding::PartVersion;
use crate::encoding::decode_part;
use crate::encoding::encode_part;
use crate::key;
use crate::walk::Unread;
use crate::walk::is_older;

impl Part {
    /// Returns the version that an object refers to.
    pub(crate) fn sealed(&self, etag: &str) -> Option<&PartVersion> {
        self.versions.iter().find(|version| version.sealed && version.record.part.etag == etag)
    }
}

impl ObjectRecord {
    /// Returns the numbers and etags of the parts that the object was made from.
    pub(crate) fn part_ids(&self) -> impl Iterator<Item = (u32, &str)> {
        let parts = match &self.contents {
            Contents::Chunks(_) => &[][..],
            Contents::Parts { parts, .. } => parts,
        };
        parts.iter().map(|part| (part.number, part.etag.as_str()))
    }

    /// Returns the etag with which the object refers to a part of the upload, if it
    /// does.
    pub(crate) fn part_etag(&self, of: Uuid, number: u32) -> Option<&str> {
        match &self.contents {
            Contents::Parts { upload, parts } if *upload == of => {
                let index = parts.binary_search_by_key(&number, |part| part.number).ok()?;
                Some(&parts[index].etag)
            }
            _ => None,
        }
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn part_commit(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        number: u32,
        mut part: NewPart,
    ) -> Result<(), Error> {
        let key = key::part(upload, number)?;
        let started = part.started.take();
        let new = PartVersion { record: PartRecord { created_ms: now_ms(), part }, sealed: false };
        // Its chunks can move
        let identity = |version: &PartVersion| (version.record.created_ms, version.record.part.etag.clone());
        let end = Instant::now() + self.patience;
        let mut first = None;
        loop {
            let show = async || self.upload_show(bucket, name, upload).await;
            let (object, _) = self.until(end, show).await?;
            let found = self.until(end, async || self.part_find(&key).await).await?;
            let expected = found.as_ref().map(|(_, stored)| stored.version);
            let old = found.as_ref().map(|(_, stored)| stored.value.clone()).unwrap_or_default();
            let mut versions = found.map(|(part, _)| part.versions).unwrap_or_default();
            let last = versions.last().map(identity);
            // It was our own write and its reply was lost, or somebody else has written
            // one since the first try, which counts as if ours had been there before
            if last == Some(identity(&new)) || first.as_ref().is_some_and(|first| *first != last) {
                return Ok(());
            }
            first = Some(last);
            versions.retain(|version| version.sealed);
            versions.push(new.clone());
            let value = encode_part(&Part { object, versions }, &old);
            if started.is_some_and(|started| started.elapsed() >= MAX_WRITE_TIME) {
                return Err(Error::TooSlow);
            }
            match self.store.record_put(&key, value, expected).await.map_err(Error::from) {
                Ok(Some(_)) => return Ok(()),
                Err(error) if !self.wait(&error, end).await => return Err(error),
                _ => {}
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
        self.upload_show(bucket, name, upload).await?;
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
        // What is remembered may be from before the object was made
        for read in [read, Read::Fresh] {
            let Some(value) = self.read(&key, read).await? else { return Ok(None) };
            if let Some(version) = decode_part(&key, &value)?.sealed(&part.etag) {
                return Ok(Some(version.record.clone()));
            }
        }
        Ok(None)
    }

    pub(crate) async fn part_clean(&self, min_age: Duration) -> Result<usize, Error> {
        let is_old = |since_ms| is_older(since_ms, min_age);
        let mut pages = self.pages(key::PARTS);
        let (mut deleted, mut unread) = (0, Unread::default());
        // Parts of the same upload come one after the other
        let (mut last, mut object, mut is_checked) = (None, None, false);
        while let Some(page) = pages.next().await? {
            for stored in &page {
                let Some(part) = unread.skip(decode_part(&stored.key, &stored.value))? else { continue };
                let Some((upload, number)) = key::parse_part(&stored.key) else { continue };
                if last != Some(upload) {
                    (last, is_checked) = (Some(upload), false);
                    // If nobody can tell, it may go on
                    let over = self.upload_over(&part.object, upload, is_old).await;
                    object = unread.skip(over)?.flatten();
                }
                let Some(found) = &object else { continue };
                // Most are just what their object needs
                let etag = found.as_ref().and_then(|object| object.part_etag(upload, number));
                let is_needed = etag.is_some_and(|etag| part.sealed(etag).is_some());
                if (is_needed && part.versions.len() == 1)
                    || !part.versions.iter().all(|version| is_old(version.record.created_ms))
                {
                    continue;
                }
                // The upload or the object may only be lost, or have been until a moment ago
                if !is_checked {
                    self.guards_check().await?;
                    let over = self.upload_over(&part.object, upload, is_old).await;
                    object = unread.skip(over)?.flatten();
                    self.guards_check().await?;
                    is_checked = true;
                }
                let Some(object) = &object else { continue };
                deleted += usize::from(self.part_trim(stored, object.as_ref()).await?);
            }
        }
        unread.end(deleted)
    }

    /// Returns the part that an upload can be completed with, if it has this etag.
    pub(crate) async fn part_with(&self, upload: Uuid, number: u32, etag: &str) -> Result<PartRecord, Error> {
        let found = self.part_find(&key::part(upload, number)?).await?;
        let last = found.and_then(|(mut part, _)| part.versions.pop()).map(|version| version.record);
        last.filter(|last| last.part.etag == etag).ok_or(Error::InvalidPart { number })
    }

    /// Makes sure that a part with this etag doesn't change any more.
    pub(crate) async fn part_seal(&self, upload: Uuid, number: u32, etag: &str) -> Result<PartRef, Error> {
        let key = key::part(upload, number)?;
        loop {
            let found = self.part_find(&key).await?;
            let Some((mut part, stored)) = found else { return Err(Error::InvalidPart { number }) };
            let last = part.versions.last_mut().filter(|last| last.record.part.etag == etag);
            let last = last.ok_or(Error::InvalidPart { number })?;
            let NewPart { size, checksum, .. } = &last.record.part;
            let sealed = PartRef { number, size: *size, etag: etag.to_owned(), checksum: checksum.clone() };
            if last.sealed {
                return Ok(sealed);
            }
            last.sealed = true;
            if self
                .store
                .record_put(&key, encode_part(&part, &stored.value), Some(stored.version))
                .await?
                .is_some()
            {
                return Ok(sealed);
            }
        }
    }

    /// Deletes an upload, and its parts without those that the object refers to.
    pub(crate) async fn upload_clean(&self, object: &str, upload: Uuid) -> Result<(), Error> {
        self.record_remove(&key::upload(object, upload)).await?;
        // Only after that: an object that comes later is taken back
        let object = self.object_find(object).await?.map(|found| found.object);
        let mut pages = self.pages(&key::parts(upload));
        while let Some(page) = pages.next().await? {
            for trimmed in join_all(page.iter().map(|stored| self.part_trim(stored, object.as_ref()))).await {
                trimmed?;
            }
        }
        Ok(())
    }

    /// If an upload is over, returns the object that is there now, which may refer to
    /// its parts.
    async fn upload_over(
        &self,
        object: &str,
        upload: Uuid,
        is_old: impl Fn(u64) -> bool,
    ) -> Result<Option<Option<ObjectRecord>>, Error> {
        if let Some((started, stored)) = self.upload_find(object, upload).await? {
            let since_ms = started.aborted_ms.or(started.completing.map(|completing| completing.since_ms));
            if !since_ms.is_some_and(is_old) {
                return Ok(None);
            }
            self.guards_check().await?;
            // If it has changed, then somebody completes it again
            if !self.store.record_delete(&stored.key, stored.version).await? {
                return Ok(None);
            }
        }
        // Only after that: an object may still have come before
        Ok(Some(self.object_find(object).await?.map(|found| found.object)))
    }

    /// Deletes what a part of an upload that is over has, without what the object
    /// refers to. Returns whether there was anything to delete.
    async fn part_trim(&self, stored: &StoredRecord, object: Option<&ObjectRecord>) -> Result<bool, Error> {
        let Some((upload, number)) = key::parse_part(&stored.key) else { return Ok(false) };
        let mut part = decode_part(&stored.key, &stored.value)?;
        let etag = object.and_then(|object| object.part_etag(upload, number));
        let Some(kept) = etag.and_then(|etag| part.sealed(etag)).cloned() else {
            return Ok(self.store.record_delete(&stored.key, stored.version).await?);
        };
        if part.versions.len() == 1 {
            return Ok(false);
        }
        part.versions = vec![kept];
        Ok(self
            .store
            .record_put(&stored.key, encode_part(&part, &stored.value), Some(stored.version))
            .await?
            .is_some())
    }

    pub(crate) async fn part_find(&self, key: &str) -> Result<Option<(Part, StoredRecord)>, Error> {
        let stored = self.store.record_get(key).await?;
        stored.map(|stored| Ok((decode_part(key, &stored.value)?, stored))).transpose()
    }
}
