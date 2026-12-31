use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::SystemTime;

use bytes::Bytes;
use ouroblob::objects::BucketChange;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectEntry;
use crate::ObjectList;
use crate::ObjectPart;
use crate::ObjectReader;
use crate::Part;
use crate::PartId;
use crate::PartList;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadEntry;
use crate::UploadList;
use crate::Writer;
use crate::WriterOptions;

/// Stands in for the nodes in the tests of this crate. Clones are the same store.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemoryStore {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    buckets: BTreeMap<String, MemoryBucket>,
    uploads_made: u64,
    /// What every question about an object is answered with, if anything.
    head_error: Option<fn() -> StoreError>,
}

#[derive(Debug)]
struct MemoryBucket {
    bucket: Bucket,
    objects: BTreeMap<String, MemoryObject>,
    /// By the name of the object and the id.
    uploads: BTreeMap<(String, String), MemoryUpload>,
}

#[derive(Clone, Debug)]
struct MemoryObject {
    object: Object,
    data: Vec<Bytes>,
}

#[derive(Debug)]
struct MemoryUpload {
    created: SystemTime,
    options: WriterOptions,
    parts: BTreeMap<u32, (Part, Vec<Bytes>)>,
}

impl MemoryStore {
    /// Makes an empty store.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Has it fail to say anything about an object, or answer again.
    pub(crate) fn set_head_error(&self, error: Option<fn() -> StoreError>) {
        self.lock().head_error = error;
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn bucket(&mut self, bucket: &str) -> Result<&mut MemoryBucket, StoreError> {
        self.buckets.get_mut(bucket).ok_or(StoreError::NoBucket)
    }

    fn upload(&mut self, upload: &Upload) -> Result<&mut MemoryUpload, StoreError> {
        let key = (upload.name.clone(), upload.id.clone());
        self.bucket(&upload.bucket)?.uploads.get_mut(&key).ok_or(StoreError::NoUpload)
    }
}

impl MemoryBucket {
    fn object(&self, name: &str) -> Result<&MemoryObject, StoreError> {
        self.objects.get(name).ok_or(StoreError::NoObject)
    }

    fn check(&self, name: &str, condition: Option<&Condition>) -> Result<(), StoreError> {
        match (condition, self.object(name)) {
            (Some(Condition::Absent), Ok(_)) => Err(StoreError::ConditionFailed),
            (Some(Condition::Etag(_)), Err(error)) => Err(error),
            (Some(Condition::Etag(etag)), Ok(found)) if found.object.etag != *etag => {
                Err(StoreError::ConditionFailed)
            }
            _ => Ok(()),
        }
    }

    /// Makes an object of the data, or replaces it.
    fn put(
        &mut self,
        name: &str,
        options: WriterOptions,
        data: Vec<Bytes>,
        parts: Vec<ObjectPart>,
        etag: String,
        checksum: Option<String>,
    ) -> Object {
        let WriterOptions { headers, metadata, tags, condition: _ } = options;
        let (size, modified) = (length(&data), SystemTime::now());
        let object = Object { size, etag, checksum, modified, headers, metadata, tags, parts };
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
    type PartWriter = MemoryPartWriter;

    async fn bucket_create(&self, bucket: &str) -> Result<(), StoreError> {
        let mut state = self.lock();
        if state.buckets.contains_key(bucket) {
            return Err(StoreError::BucketExists);
        }
        let name = bucket.to_owned();
        let new =
            Bucket { name: name.clone(), created: SystemTime::now(), cors: Vec::new(), expiry: Vec::new() };
        let empty = MemoryBucket { bucket: new, objects: BTreeMap::new(), uploads: BTreeMap::new() };
        state.buckets.insert(name, empty);
        Ok(())
    }

    async fn bucket_get(&self, bucket: &str) -> Result<Bucket, StoreError> {
        Ok(self.lock().bucket(bucket)?.bucket.clone())
    }

    async fn bucket_list(&self) -> Result<Vec<Bucket>, StoreError> {
        Ok(self.lock().buckets.values().map(|found| found.bucket.clone()).collect())
    }

    async fn bucket_delete(&self, bucket: &str) -> Result<(), StoreError> {
        let mut state = self.lock();
        let found = state.bucket(bucket)?;
        if !found.objects.is_empty() || !found.uploads.is_empty() {
            return Err(StoreError::BucketNotEmpty);
        }
        state.buckets.remove(bucket);
        Ok(())
    }

    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), StoreError> {
        let mut state = self.lock();
        let bucket = &mut state.bucket(bucket)?.bucket;
        match change {
            BucketChange::Cors(rules) => bucket.cors = rules,
            BucketChange::Expiry(rules) => bucket.expiry = rules,
        }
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

    async fn object_refresh(&self, _: &str, _: &str) -> Result<(), StoreError> {
        Ok(())
    }

    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError> {
        let mut state = self.lock();
        if let Some(error) = state.head_error {
            return Err(error());
        }
        Ok(state.bucket(bucket)?.object(name)?.object.clone())
    }

    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ObjectList, StoreError> {
        let mut state = self.lock();
        let mut list = ObjectList::default();
        let mut last = start_after.map(str::to_owned);
        for (name, found) in
            state.bucket(bucket)?.objects.range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
        {
            let Some(rest) = name.strip_prefix(prefix) else { break };
            let common = delimiter.and_then(|delimiter| {
                rest.find(delimiter).map(|at| &name[..prefix.len() + at + delimiter.len()])
            });
            if start_after.is_some_and(|after| name.as_str() <= after)
                || common.is_some() && common == last.as_deref()
            {
                continue;
            }
            if list.objects.len() + list.prefixes.len() == limit {
                list.next = last;
                break;
            }
            last = Some(common.unwrap_or(name).to_owned());
            match common {
                Some(common) => list.prefixes.push(common.to_owned()),
                None => {
                    let Object { size, etag, modified, .. } = found.object.clone();
                    list.objects.push(ObjectEntry { name: name.clone(), size, etag, modified });
                }
            }
        }
        Ok(list)
    }

    async fn object_delete(&self, bucket: &str, name: &str, etag: Option<&str>) -> Result<(), StoreError> {
        let mut state = self.lock();
        let bucket = state.bucket(bucket)?;
        if let Some(etag) = etag
            && bucket.object(name)?.object.etag != etag
        {
            return Err(StoreError::ConditionFailed);
        }
        bucket.objects.remove(name);
        Ok(())
    }

    async fn object_tag(
        &self,
        bucket: &str,
        name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(), StoreError> {
        let mut state = self.lock();
        let found = state.bucket(bucket)?.objects.get_mut(name).ok_or(StoreError::NoObject)?;
        found.object.tags = tags;
        Ok(())
    }

    async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<String, StoreError> {
        let mut state = self.lock();
        state.uploads_made += 1;
        let id = format!("upload-{}", state.uploads_made);
        let upload = MemoryUpload { created: SystemTime::now(), options, parts: BTreeMap::new() };
        state.bucket(bucket)?.uploads.insert((name.to_owned(), id.clone()), upload);
        Ok(id)
    }

    async fn upload_writer(&self, upload: &Upload, part: u32) -> Result<MemoryPartWriter, StoreError> {
        self.lock().upload(upload)?;
        Ok(MemoryPartWriter { store: self.clone(), upload: upload.clone(), number: part, data: Vec::new() })
    }

    async fn upload_parts(&self, upload: &Upload, parts: &[PartId]) -> Result<Vec<Part>, StoreError> {
        let mut state = self.lock();
        let found = state.upload(upload)?;
        let find = |id: &PartId| found.parts.get(&id.number).filter(|(part, _)| part.etag == id.etag);
        parts.iter().map(|id| find(id).map(|(part, _)| part.clone()).ok_or(StoreError::NoPart)).collect()
    }

    async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[PartId],
        etag: String,
        checksum: Option<String>,
        condition: Option<Condition>,
    ) -> Result<Object, StoreError> {
        let mut state = self.lock();
        let found = state.upload(upload)?;
        let (mut data, mut made_of) = (Vec::new(), Vec::new());
        for part in parts {
            match found.parts.get(&part.number) {
                Some((found, pieces)) if found.etag == part.etag => {
                    data.extend_from_slice(pieces);
                    let Part { number, size, checksum, .. } = found.clone();
                    made_of.push(ObjectPart { number, size, checksum });
                }
                _ => return Err(StoreError::NoPart),
            }
        }
        let options = found.options.clone();
        let bucket = state.bucket(&upload.bucket)?;
        bucket.check(&upload.name, condition.as_ref())?;
        bucket.uploads.remove(&(upload.name.clone(), upload.id.clone()));
        Ok(bucket.put(&upload.name, options, data, made_of, etag, checksum))
    }

    async fn upload_abort(&self, upload: &Upload) -> Result<(), StoreError> {
        let mut state = self.lock();
        state.upload(upload)?;
        state.bucket(&upload.bucket)?.uploads.remove(&(upload.name.clone(), upload.id.clone()));
        Ok(())
    }

    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        after: Option<(&str, Option<&str>)>,
        limit: usize,
    ) -> Result<UploadList, StoreError> {
        let mut state = self.lock();
        let is_after = |name: &str, id: &str| match after {
            None => true,
            Some((after, None)) => name > after,
            Some((after, Some(after_id))) => (name, id) > (after, after_id),
        };
        let mut uploads = (state.bucket(bucket)?.uploads.iter())
            .filter(|((name, id), _)| name.starts_with(prefix) && is_after(name, id))
            .map(|((name, id), upload)| UploadEntry {
                name: name.clone(),
                id: id.clone(),
                created: upload.created,
            });
        Ok(UploadList { uploads: uploads.by_ref().take(limit).collect(), more: uploads.next().is_some() })
    }

    async fn part_list(&self, upload: &Upload, after: u32, limit: usize) -> Result<PartList, StoreError> {
        let mut state = self.lock();
        let mut parts =
            state.upload(upload)?.parts.range(after.saturating_add(1)..).map(|(_, (part, _))| part.clone());
        Ok(PartList { parts: parts.by_ref().take(limit).collect(), more: parts.next().is_some() })
    }
}

/// Writes an object of a [`MemoryStore`].
#[derive(Debug)]
pub(crate) struct MemoryObjectWriter {
    store: MemoryStore,
    bucket: String,
    name: String,
    options: WriterOptions,
    data: Vec<Bytes>,
}

impl Writer for MemoryObjectWriter {
    type Written = Object;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        self.data.push(data);
        Ok(())
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Object, StoreError> {
        let mut state = self.store.lock();
        let bucket = state.bucket(&self.bucket)?;
        bucket.check(&self.name, self.options.condition.as_ref())?;
        Ok(bucket.put(&self.name, self.options, self.data, Vec::new(), etag, checksum))
    }
}

/// Writes a part of an upload of a [`MemoryStore`].
#[derive(Debug)]
pub(crate) struct MemoryPartWriter {
    store: MemoryStore,
    upload: Upload,
    number: u32,
    data: Vec<Bytes>,
}

impl Writer for MemoryPartWriter {
    type Written = Part;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        self.data.push(data);
        Ok(())
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Part, StoreError> {
        let mut state = self.store.lock();
        let part = Part {
            number: self.number,
            size: length(&self.data),
            etag,
            checksum,
            modified: SystemTime::now(),
        };
        state.upload(&self.upload)?.parts.insert(self.number, (part.clone(), self.data));
        Ok(part)
    }
}

/// Reads an object of a [`MemoryStore`].
#[derive(Debug)]
pub(crate) struct MemoryObjectReader {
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

#[cfg(test)]
#[path = "tests/memory.rs"]
mod tests;
