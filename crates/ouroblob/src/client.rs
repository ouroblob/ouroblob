use std::rc::Rc;

use ouroblob_catalog::BucketChange;
use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Headers;
use ouroblob_catalog::NewUpload;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_trust::Trust;
use ouroblob_types::Uuid;

use crate::archives::Archives;
use crate::chunk_writer::LateCopies;
use crate::nodes::Nodes;
use crate::object::time;
use crate::objects::Bucket;
use crate::objects::BufferBudget;
use crate::objects::Condition;
use crate::objects::Error;
use crate::objects::Object;
use crate::objects::ObjectList;
use crate::objects::Part;
use crate::objects::Upload;
use crate::objects::UploadEntry;
use crate::objects::UploadOptions;
use crate::restores::Restores;

/// Stores objects, and reads them. Clones share all they know and all connections.
///
/// It stays on the thread that made it.
#[derive(Debug)]
pub struct Client<C, K> {
    pub(crate) catalog: Rc<C>,
    pub(crate) nodes: Rc<Nodes<K>>,
    pub(crate) buffers: BufferBudget,
    pub(crate) late: Rc<LateCopies>,
    pub(crate) archives: Rc<Archives>,
    pub(crate) restores: Rc<Restores>,
}

impl<C, K> Clone for Client<C, K> {
    fn clone(&self) -> Self {
        Self {
            catalog: self.catalog.clone(),
            nodes: self.nodes.clone(),
            buffers: self.buffers.clone(),
            late: self.late.clone(),
            archives: self.archives.clone(),
            restores: self.restores.clone(),
        }
    }
}

impl<C: Catalog, K: Cluster> Client<C, K> {
    /// Makes a client of this catalog and these nodes. It reads from nodes in `zone` if it
    /// can, unless that is empty.
    pub fn new(catalog: C, cluster: K, zone: &str) -> Self {
        let nodes = Rc::new(Nodes::new(cluster, zone.to_owned()));
        let (late, archives, restores) = Default::default();
        Self { catalog: Rc::new(catalog), nodes, buffers: BufferBudget::default(), late, archives, restores }
    }

    /// Uses this budget for what is read ahead and not stored yet. Without this, each new
    /// client has a default one for itself.
    pub fn with_buffers(self, buffers: BufferBudget) -> Self {
        Self { buffers, ..self }
    }

    /// Proves to the nodes that it belongs to the cluster, and has them prove it, too. That is
    /// needed to restore what is lost. It counts for all clones.
    pub fn with_trust(self, trust: Trust) -> Self {
        self.nodes.set_trust(trust);
        self
    }

    /// Creates a bucket.
    ///
    /// # Errors
    ///
    /// When it exists, the name is not allowed, or the catalog fails.
    pub async fn bucket_create(&self, bucket: &str) -> Result<Bucket, Error> {
        let record = self.catalog.bucket_create(bucket).await?;
        Ok(Bucket::new(bucket.to_owned(), record))
    }

    /// Returns a bucket.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn bucket_get(&self, bucket: &str) -> Result<Bucket, Error> {
        let record = self.bucket_find(bucket, Read::Cached).await?;
        Ok(Bucket::new(bucket.to_owned(), record))
    }

    /// Returns all buckets, in the order of their names.
    ///
    /// # Errors
    ///
    /// When the catalog fails.
    pub async fn bucket_list(&self) -> Result<Vec<Bucket>, Error> {
        let buckets = self.catalog.bucket_list().await?;
        Ok(buckets.into_iter().map(|(name, record)| Bucket::new(name, record)).collect())
    }

    /// Deletes a bucket.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, it has objects or uploads, or the catalog fails.
    pub async fn bucket_delete(&self, bucket: &str) -> Result<(), Error> {
        Ok(self.catalog.bucket_delete(bucket).await?)
    }

    /// Replaces the settings of one kind of a bucket, and nothing else of it. Other processes
    /// may go by the old ones for some milliseconds, or for up to 10 seconds if they lose
    /// their connection to the catalog.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), Error> {
        Ok(self.catalog.bucket_configure(bucket, change).await?)
    }

    /// Returns what is known about an object.
    ///
    /// # Errors
    ///
    /// When there is no such bucket or object, or the catalog fails.
    pub async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, Error> {
        Ok(self.object_find(bucket, name, Read::Cached).await?.into())
    }

    /// Asks the store of the catalog what is known about an object, and remembers that.
    /// Without this, another process may have replaced the object a moment ago. So it is
    /// for whoever is about to refuse a request because of what the object is.
    ///
    /// # Errors
    ///
    /// When the name is not allowed, or the catalog fails.
    pub async fn object_refresh(&self, bucket: &str, name: &str) -> Result<(), Error> {
        self.catalog.object_get(bucket, name, Read::Fresh).await?;
        Ok(())
    }

    /// Lists up to `limit` objects and common prefixes, of the objects whose names
    /// start with `prefix` and come after `start_after`.
    ///
    /// Names that have the delimiter after `prefix` are not listed: what they have in
    /// common up to the delimiter is, once. An empty delimiter is none. If
    /// `start_after` is itself such a common prefix, everything in it is left out.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<ObjectList, Error> {
        let page = self.catalog.object_list(bucket, prefix, delimiter, start_after, limit).await?;
        if page.objects.is_empty() && page.prefixes.is_empty() {
            self.bucket_find(bucket, Read::Fresh).await?;
        }
        Ok(page.into())
    }

    /// Deletes an object, but only if it has this etag, if one is given. If there is no
    /// object, that is fine without an etag.
    ///
    /// # Errors
    ///
    /// When the object has another etag, there is no such bucket, or the catalog fails.
    pub async fn object_delete(&self, bucket: &str, name: &str, etag: Option<&str>) -> Result<(), Error> {
        let deleted = self.catalog.object_delete(bucket, name, etag).await;
        if matches!(deleted, Ok(None) | Err(ouroblob_catalog::Error::ConditionFailed { found: None })) {
            self.bucket_find(bucket, Read::Fresh).await?;
        }
        deleted?;
        Ok(())
    }

    /// Replaces the tags of an object, and nothing else of it.
    ///
    /// # Errors
    ///
    /// When there is no such bucket or object, or the catalog fails.
    pub async fn object_tag(&self, bucket: &str, name: &str, tags: Headers) -> Result<(), Error> {
        if self.catalog.object_tag(bucket, name, tags).await? {
            return Ok(());
        }
        self.bucket_find(bucket, Read::Fresh).await?;
        Err(Error::NoSuchObject { bucket: bucket.to_owned(), name: name.to_owned() })
    }

    pub(crate) async fn bucket_find(&self, bucket: &str, read: Read) -> Result<BucketRecord, Error> {
        let found = self.catalog.bucket_get(bucket, read).await?;
        Ok(found.ok_or_else(|| ouroblob_catalog::Error::NoSuchBucket { bucket: bucket.to_owned() })?)
    }

    pub(crate) async fn object_find(
        &self,
        bucket: &str,
        name: &str,
        read: Read,
    ) -> Result<ObjectRecord, Error> {
        if let Some(object) = self.catalog.object_get(bucket, name, read).await? {
            return Ok(object);
        }
        // That something isn't there always comes from the store
        self.bucket_find(bucket, Read::Fresh).await?;
        Err(Error::NoSuchObject { bucket: bucket.to_owned(), name: name.to_owned() })
    }
}

/// Uploads of objects in parts.
impl<C: Catalog, K: Cluster> Client<C, K> {
    /// Starts an upload of an object in parts.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, the name is not allowed, or the catalog fails.
    pub async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: UploadOptions,
    ) -> Result<Upload, Error> {
        let UploadOptions { headers, metadata, tags } = options;
        let id = self.catalog.upload_create(bucket, name, NewUpload { headers, metadata, tags }).await?;
        Ok(Upload { bucket: bucket.to_owned(), name: name.to_owned(), id })
    }

    /// Returns the parts with these numbers and etags, to complete the upload with them.
    /// It also works when the object was already made from the same parts.
    ///
    /// # Errors
    ///
    /// When there is no such upload and no such object, a part isn't there with its etag,
    /// or the catalog fails.
    pub async fn upload_parts(&self, upload: &Upload, parts: &[(u32, String)]) -> Result<Vec<Part>, Error> {
        let Upload { bucket, name, id } = upload;
        let found = self.catalog.upload_parts(bucket, name, *id, parts).await?;
        Ok(parts.iter().zip(found).map(|((number, _), record)| Part::new(*number, record)).collect())
    }

    /// Makes an object from the parts with these numbers and etags, and ends the
    /// upload. `etag` and `checksum` are those of the object.
    ///
    /// # Errors
    ///
    /// When there is no such upload, a part isn't there with its etag, they aren't in
    /// order, the condition isn't met, or the catalog fails. The upload stays then,
    /// but if the store of the catalog fails, it is not known whether the object exists.
    pub async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[(u32, String)],
        etag: impl Into<String>,
        checksum: Option<String>,
        condition: Option<&Condition>,
    ) -> Result<Object, Error> {
        let Upload { bucket, name, id } = upload;
        let (etag, condition) = (etag.into(), Condition::of(condition));
        self.catalog.upload_complete(bucket, name, *id, parts, etag, checksum, condition).await?;
        // If somebody has replaced it already, that is what is there now
        let object = self.catalog.object_get(bucket, name, Read::Cached).await?;
        Ok(object.ok_or(Error::Gone)?.into())
    }

    /// Ends an upload, and deletes its parts.
    ///
    /// # Errors
    ///
    /// When there is no such upload, or the catalog fails.
    pub async fn upload_abort(&self, upload: &Upload) -> Result<(), Error> {
        Ok(self.catalog.upload_abort(&upload.bucket, &upload.name, upload.id).await?)
    }

    /// Lists up to `limit` uploads of the names that start with `prefix`, after the one
    /// with the name and the id `start_after`, or without an id after all of that name. The
    /// order is always the same, but where one name starts with another, it isn't that of
    /// the names.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<UploadEntry>, Error> {
        let uploads = self.catalog.upload_list(bucket, prefix, start_after, limit).await?;
        if uploads.is_empty() {
            self.bucket_find(bucket, Read::Fresh).await?;
        }
        let entry = |found: ouroblob_catalog::Upload| UploadEntry {
            upload: Upload { bucket: bucket.to_owned(), name: found.name, id: found.id },
            created: time(found.record.created_ms),
        };
        Ok(uploads.into_iter().map(entry).collect())
    }

    /// Lists up to `limit` parts of an upload, in the order of their numbers, after the
    /// number `start_after`.
    ///
    /// # Errors
    ///
    /// When there is no such upload, or the catalog fails.
    pub async fn part_list(
        &self,
        upload: &Upload,
        start_after: u32,
        limit: usize,
    ) -> Result<Vec<Part>, Error> {
        let Upload { bucket, name, id } = upload;
        let parts = self.catalog.part_list(bucket, name, *id, start_after, limit).await?;
        Ok(parts.into_iter().map(|(number, record)| Part::new(number, record)).collect())
    }
}
