//! The trait, by what the other modules do.

use std::time::Duration;

use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
#[cfg(not(compio_sim))]
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::Records;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::BucketChange;
use crate::BucketRecord;
use crate::Catalog;
use crate::Chunk;
use crate::ChunkOwner;
use crate::Condition;
use crate::Error;
use crate::Headers;
use crate::NewObject;
use crate::NewPart;
use crate::NewUpload;
use crate::ObjectPage;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::PartRef;
use crate::Read;
use crate::RecordCatalog;
use crate::Upload;
use crate::UploadRecord;
use crate::WalkPage;

/// The catalog in Oxia.
#[cfg(not(compio_sim))]
pub type OxiaCatalog = RecordCatalog<OxiaMeta>;
/// The catalog in memory, for tests.
pub type MemoryCatalog = RecordCatalog<MemoryMeta>;

impl<S: Meta + Records> Catalog for RecordCatalog<S> {
    async fn bucket_create(&self, bucket: &str) -> Result<BucketRecord, Error> {
        self.bucket_create(bucket).await
    }

    async fn bucket_get(&self, bucket: &str, read: Read) -> Result<Option<BucketRecord>, Error> {
        self.bucket_get(bucket, read).await
    }

    async fn bucket_list(&self) -> Result<Vec<(String, BucketRecord)>, Error> {
        self.bucket_list().await
    }

    async fn bucket_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, BucketRecord)>, Error> {
        self.bucket_walk(start, limit).await
    }

    async fn bucket_delete(&self, bucket: &str) -> Result<(), Error> {
        self.bucket_delete(bucket).await
    }

    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), Error> {
        self.bucket_configure(bucket, change).await
    }

    async fn object_commit(
        &self,
        bucket: &str,
        name: &str,
        object: NewObject,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        self.object_commit(bucket, name, object, condition).await
    }

    async fn object_get(&self, bucket: &str, name: &str, read: Read) -> Result<Option<ObjectRecord>, Error> {
        self.object_get(bucket, name, read).await
    }

    async fn object_delete(
        &self,
        bucket: &str,
        name: &str,
        etag: Option<&str>,
    ) -> Result<Option<ObjectRecord>, Error> {
        self.object_delete(bucket, name, etag).await
    }

    async fn object_tag(&self, bucket: &str, name: &str, tags: Headers) -> Result<bool, Error> {
        self.object_tag(bucket, name, tags).await
    }

    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<ObjectPage, Error> {
        self.object_list(bucket, prefix, delimiter, start_after, limit).await
    }

    async fn upload_create(&self, bucket: &str, name: &str, upload: NewUpload) -> Result<Uuid, Error> {
        self.upload_create(bucket, name, upload).await
    }

    async fn upload_get(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
    ) -> Result<Option<UploadRecord>, Error> {
        self.upload_get(bucket, name, upload).await
    }

    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<Upload>, Error> {
        self.upload_list(bucket, prefix, start_after, limit).await
    }

    async fn part_commit(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        number: u32,
        part: NewPart,
    ) -> Result<(), Error> {
        self.part_commit(bucket, name, upload, number, part).await
    }

    async fn part_list(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        start_after: u32,
        limit: usize,
    ) -> Result<Vec<(u32, PartRecord)>, Error> {
        self.part_list(bucket, name, upload, start_after, limit).await
    }

    async fn part_get(&self, upload: Uuid, part: &PartRef, read: Read) -> Result<Option<PartRecord>, Error> {
        self.part_get(upload, part, read).await
    }

    async fn upload_parts(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
    ) -> Result<Vec<PartRecord>, Error> {
        self.upload_parts(bucket, name, upload, parts).await
    }

    async fn upload_complete(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
        etag: String,
        checksum: Option<String>,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        self.upload_complete(bucket, name, upload, parts, etag, checksum, condition).await
    }

    async fn upload_abort(&self, bucket: &str, name: &str, upload: Uuid) -> Result<(), Error> {
        self.upload_abort(bucket, name, upload).await
    }

    async fn part_clean(&self, min_age: Duration) -> Result<usize, Error> {
        self.part_clean(min_age).await
    }

    async fn bucket_clean(&self, min_age: Duration) -> Result<usize, Error> {
        self.bucket_clean(min_age).await
    }

    async fn object_drop_empty(&self, bucket: &str, name: &str, min_age: Duration) -> Result<bool, Error> {
        self.object_drop_empty(bucket, name, min_age).await
    }

    async fn object_expire(&self, bucket: &str, name: &str, now_ms: u64) -> Result<bool, Error> {
        self.object_expire(bucket, name, now_ms).await
    }

    async fn upload_expire(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        now_ms: u64,
    ) -> Result<bool, Error> {
        self.upload_expire(bucket, name, upload, now_ms).await
    }

    async fn object_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, ObjectRecord)>, Error> {
        self.object_walk(bucket, start, limit).await
    }

    async fn upload_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<Upload>, Error> {
        self.upload_walk(bucket, start, limit).await
    }

    async fn part_walk(
        &self,
        upload: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(u32, PartRecord)>, Error> {
        self.part_walk(upload, start, limit).await
    }

    async fn part_chunks(
        &self,
        start_after: Option<(Uuid, u32)>,
        limit: usize,
    ) -> Result<Vec<(Uuid, u32, Vec<Chunk>)>, Error> {
        self.part_chunks(start_after, limit).await
    }

    async fn chunk_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(ChunkOwner, Vec<Chunk>)>, Error> {
        self.chunk_walk(start, limit).await
    }

    async fn chunk_is_used(&self, owner: &ChunkOwner, offset: Offset) -> Result<bool, Error> {
        Ok(self.chunk_find(owner, offset).await?.is_some())
    }

    async fn chunk_find(&self, owner: &ChunkOwner, offset: Offset) -> Result<Option<Chunk>, Error> {
        self.chunk_find(owner, offset).await
    }

    async fn chunk_replace(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        new: &[Offset],
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error> {
        self.chunk_replace(owner, old, new, started, limit).await
    }
}

#[cfg(test)]
#[path = "tests/implementation.rs"]
mod tests;
