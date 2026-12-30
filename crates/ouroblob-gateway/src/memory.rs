use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::SystemTime;

use bytes::Bytes;

use crate::Bucket;
use crate::Object;
use crate::ObjectReader;
use crate::ObjectWriter;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::WriterOptions;

/// A store in memory, for tests. Clones are the same store.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    buckets: BTreeMap<String, MemoryBucket>,
}

#[derive(Debug)]
struct MemoryBucket {
    created: SystemTime,
    objects: BTreeMap<String, MemoryObject>,
}

#[derive(Clone, Debug)]
struct MemoryObject {
    object: Object,
    data: Vec<Bytes>,
}

impl MemoryStore {
    /// Makes an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn bucket(&mut self, bucket: &str) -> Result<&mut MemoryBucket, StoreError> {
        self.buckets.get_mut(bucket).ok_or(StoreError::NoBucket)
    }
}

impl MemoryBucket {
    fn object(&self, name: &str) -> Result<&MemoryObject, StoreError> {
        self.objects.get(name).ok_or(StoreError::NoObject)
    }

    /// Makes an object of the data, or replaces it.
    fn put(&mut self, name: &str, options: WriterOptions, data: Vec<Bytes>, etag: String) -> Object {
        let WriterOptions { headers, metadata, condition: _ } = options;
        let object = Object { size: length(&data), etag, modified: SystemTime::now(), headers, metadata };
        self.objects.insert(name.to_owned(), MemoryObject { object: object.clone(), data });
        object
    }
}

fn length(data: &[Bytes]) -> u64 {
    data.iter().map(|piece| piece.len() as u64).sum()
}

impl Store for MemoryStore {
    type ObjectWriter = MemoryObjectWriter;
    type ObjectReader = MemoryObjectReader;

    async fn bucket_create(&self, bucket: &str) -> Result<(), StoreError> {
        let mut state = self.lock();
        if state.buckets.contains_key(bucket) {
            return Err(StoreError::BucketExists);
        }
        let empty = MemoryBucket { created: SystemTime::now(), objects: BTreeMap::new() };
        state.buckets.insert(bucket.to_owned(), empty);
        Ok(())
    }

    async fn bucket_get(&self, bucket: &str) -> Result<Bucket, StoreError> {
        let created = self.lock().bucket(bucket)?.created;
        Ok(Bucket { name: bucket.to_owned(), created })
    }

    async fn bucket_list(&self) -> Result<Vec<Bucket>, StoreError> {
        let state = self.lock();
        let buckets = state.buckets.iter();
        Ok(buckets.map(|(name, bucket)| Bucket { name: name.clone(), created: bucket.created }).collect())
    }

    async fn bucket_delete(&self, bucket: &str) -> Result<(), StoreError> {
        let mut state = self.lock();
        let found = state.bucket(bucket)?;
        if !found.objects.is_empty() {
            return Err(StoreError::BucketNotEmpty);
        }
        state.buckets.remove(bucket);
        Ok(())
    }

    async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<MemoryObjectWriter, StoreError> {
        self.lock().bucket(bucket)?;
        let (store, bucket, name) = (self.clone(), bucket.to_owned(), name.to_owned());
        Ok(MemoryObjectWriter { store, bucket, name, options, data: Vec::new() })
    }

    async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<MemoryObjectReader, StoreError> {
        let MemoryObject { object, data } = self.lock().bucket(bucket)?.object(name)?.clone();
        let left = match range {
            None => 0..object.size,
            Some(range) => range.resolve(object.size).ok_or(StoreError::OutsideRange)?,
        };
        Ok(MemoryObjectReader { object, data: data.into_iter(), left })
    }

    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError> {
        Ok(self.lock().bucket(bucket)?.object(name)?.object.clone())
    }

    async fn object_delete(&self, bucket: &str, name: &str) -> Result<(), StoreError> {
        self.lock().bucket(bucket)?.objects.remove(name);
        Ok(())
    }
}

/// Writes an object of a [`MemoryStore`].
#[derive(Debug)]
pub struct MemoryObjectWriter {
    store: MemoryStore,
    bucket: String,
    name: String,
    options: WriterOptions,
    data: Vec<Bytes>,
}

impl ObjectWriter for MemoryObjectWriter {
    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        self.data.push(data);
        Ok(())
    }

    async fn close(self, etag: String) -> Result<Object, StoreError> {
        let mut state = self.store.lock();
        let bucket = state.bucket(&self.bucket)?;
        Ok(bucket.put(&self.name, self.options, self.data, etag))
    }
}

/// Reads an object of a [`MemoryStore`].
#[derive(Debug)]
pub struct MemoryObjectReader {
    object: Object,
    data: std::vec::IntoIter<Bytes>,
    /// What to read of the pieces that are left, from the start of the first one.
    left: std::ops::Range<u64>,
}

impl ObjectReader for MemoryObjectReader {
    fn object(&self) -> &Object {
        &self.object
    }

    async fn read(&mut self) -> Result<Option<Bytes>, StoreError> {
        while !self.left.is_empty()
            && let Some(piece) = self.data.next()
        {
            let length = piece.len() as u64;
            let wanted = self.left.start.min(length) as usize..self.left.end.min(length) as usize;
            self.left = self.left.start.saturating_sub(length)..self.left.end.saturating_sub(length);
            if !wanted.is_empty() {
                return Ok(Some(piece.slice(wanted)));
            }
        }
        Ok(None)
    }
}
