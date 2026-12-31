use std::collections::BTreeMap;
use std::convert::Infallible;
use std::rc::Rc;

use bytes::Bytes;
use futures_channel::mpsc;
use futures_channel::oneshot;
use ouroblob::objects::BucketChange;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectList;
use crate::Part;
use crate::PartId;
use crate::PartList;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadList;
use crate::Writer;
use crate::WriterOptions;

/// A store that is never left halfway through a change. A client can go away at any
/// moment, and its request is dropped then, but a change has several steps.
#[derive(Debug)]
pub(crate) struct SteadyStore<S> {
    store: Rc<S>,
    background: Background,
}

impl<S> SteadyStore<S> {
    pub(crate) fn new(store: Rc<S>, background: Background) -> Self {
        Self { store, background }
    }
}

impl<S: Store> Store for SteadyStore<S> {
    type ObjectWriter = SteadyWriter<S::ObjectWriter>;
    type ObjectReader = S::ObjectReader;
    type PartWriter = SteadyWriter<S::PartWriter>;

    async fn bucket_create(&self, bucket: &str) -> Result<(), StoreError> {
        let (store, bucket) = (self.store.clone(), bucket.to_owned());
        self.background.finish(async move { store.bucket_create(&bucket).await }).await
    }

    async fn bucket_get(&self, bucket: &str) -> Result<Bucket, StoreError> {
        self.store.bucket_get(bucket).await
    }

    async fn bucket_list(&self) -> Result<Vec<Bucket>, StoreError> {
        self.store.bucket_list().await
    }

    async fn bucket_delete(&self, bucket: &str) -> Result<(), StoreError> {
        let (store, bucket) = (self.store.clone(), bucket.to_owned());
        self.background.finish(async move { store.bucket_delete(&bucket).await }).await
    }

    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), StoreError> {
        let (store, bucket) = (self.store.clone(), bucket.to_owned());
        self.background.finish(async move { store.bucket_configure(&bucket, change).await }).await
    }

    async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<Self::ObjectWriter, StoreError> {
        let writer = self.store.object_writer(bucket, name, options).await?;
        Ok(SteadyWriter::new(writer, self.background.clone()))
    }

    async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<S::ObjectReader, StoreError> {
        self.store.object_reader(bucket, name, range).await
    }

    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError> {
        self.store.object_head(bucket, name).await
    }

    async fn object_refresh(&self, bucket: &str, name: &str) -> Result<(), StoreError> {
        self.store.object_refresh(bucket, name).await
    }

    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ObjectList, StoreError> {
        self.store.object_list(bucket, prefix, delimiter, start_after, limit).await
    }

    async fn object_delete(&self, bucket: &str, name: &str, etag: Option<&str>) -> Result<(), StoreError> {
        let (store, bucket, name) = (self.store.clone(), bucket.to_owned(), name.to_owned());
        let etag = etag.map(str::to_owned);
        self.background
            .finish(async move { store.object_delete(&bucket, &name, etag.as_deref()).await })
            .await
    }

    async fn object_tag(
        &self,
        bucket: &str,
        name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(), StoreError> {
        let (store, bucket, name) = (self.store.clone(), bucket.to_owned(), name.to_owned());
        self.background.finish(async move { store.object_tag(&bucket, &name, tags).await }).await
    }

    async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<String, StoreError> {
        let (store, bucket, name) = (self.store.clone(), bucket.to_owned(), name.to_owned());
        self.background.finish(async move { store.upload_create(&bucket, &name, options).await }).await
    }

    async fn upload_writer(&self, upload: &Upload, part: u32) -> Result<Self::PartWriter, StoreError> {
        let writer = self.store.upload_writer(upload, part).await?;
        Ok(SteadyWriter::new(writer, self.background.clone()))
    }

    async fn upload_parts(&self, upload: &Upload, parts: &[PartId]) -> Result<Vec<Part>, StoreError> {
        self.store.upload_parts(upload, parts).await
    }

    async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[PartId],
        etag: String,
        checksum: Option<String>,
        condition: Option<Condition>,
    ) -> Result<Object, StoreError> {
        let (store, upload, parts) = (self.store.clone(), upload.clone(), parts.to_vec());
        let complete = async move { store.upload_complete(&upload, &parts, etag, checksum, condition).await };
        self.background.finish(complete).await
    }

    async fn upload_abort(&self, upload: &Upload) -> Result<(), StoreError> {
        let (store, upload) = (self.store.clone(), upload.clone());
        self.background.finish(async move { store.upload_abort(&upload).await }).await
    }

    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        after: Option<(&str, Option<&str>)>,
        limit: usize,
    ) -> Result<UploadList, StoreError> {
        self.store.upload_list(bucket, prefix, after, limit).await
    }

    async fn part_list(&self, upload: &Upload, after: u32, limit: usize) -> Result<PartList, StoreError> {
        self.store.part_list(upload, after, limit).await
    }

    async fn until_settled(&self) {
        self.store.until_settled().await;
    }
}

/// Writes data that nobody needs if the client goes away, until it is closed.
#[derive(Debug)]
pub(crate) struct SteadyWriter<W> {
    writer: W,
    background: Background,
}

impl<W> SteadyWriter<W> {
    pub(crate) fn new(writer: W, background: Background) -> Self {
        Self { writer, background }
    }
}

impl<W: Writer> Writer for SteadyWriter<W> {
    type Written = W::Written;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        self.writer.write(data).await
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<W::Written, StoreError> {
        let Self { writer, background } = self;
        background.finish(writer.close(etag, checksum)).await
    }
}

/// Runs work that goes on when nobody waits for it any more, as when the client is gone.
#[derive(Clone, Debug)]
pub(crate) struct Background {
    /// It sends nothing, but tells when it is gone.
    _running: mpsc::UnboundedSender<Infallible>,
}

/// Ends once there is no [`Background`] any more, and all of its work is done.
pub(crate) type Running = mpsc::UnboundedReceiver<Infallible>;

impl Background {
    pub(crate) fn new() -> (Self, Running) {
        let (_running, ended) = mpsc::unbounded();
        (Self { _running }, ended)
    }

    /// Does the work to its end, also if this is dropped before.
    pub(crate) async fn finish<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, StoreError>> + 'static,
    ) -> Result<T, StoreError> {
        let (sender, receiver) = oneshot::channel();
        let running = self.clone();
        let task = async move {
            if let Err(Err(error)) = sender.send(work.await) {
                tracing::debug!(%error, "something failed after its client had gone");
            }
            drop(running);
        };
        compio::runtime::spawn(task).detach();
        receiver.await.unwrap_or_else(|_| Err(StoreError::Other("a panic ended it".into())))
    }
}

#[cfg(test)]
#[path = "tests/steady_store.rs"]
mod tests;
