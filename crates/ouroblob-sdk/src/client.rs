use std::rc::Rc;

use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;

use crate::Bucket;
use crate::BufferBudget;
use crate::Error;
use crate::Object;
use crate::ObjectList;
use crate::chunk_writer::LateCopies;
use crate::nodes::Nodes;

/// Stores objects, and reads them. Clones share all they know and all connections.
///
/// It stays on the thread that made it.
#[derive(Debug)]
pub struct Client<C, K> {
    pub(crate) catalog: Rc<C>,
    pub(crate) nodes: Rc<Nodes<K>>,
    pub(crate) buffers: BufferBudget,
    pub(crate) late: Rc<LateCopies>,
}

impl<C, K> Clone for Client<C, K> {
    fn clone(&self) -> Self {
        Self {
            catalog: self.catalog.clone(),
            nodes: self.nodes.clone(),
            buffers: self.buffers.clone(),
            late: self.late.clone(),
        }
    }
}

impl<C: Catalog, K: Cluster> Client<C, K> {
    /// Makes a client of this catalog and these nodes. It reads from nodes in `zone` if it
    /// can, unless that is empty.
    pub fn new(catalog: C, cluster: K, zone: &str) -> Self {
        let nodes = Rc::new(Nodes::new(cluster, zone.to_owned()));
        Self { catalog: Rc::new(catalog), nodes, buffers: BufferBudget::default(), late: Rc::default() }
    }

    /// Uses this budget for what is read ahead and not stored yet. Without this, each new
    /// client has a default one for itself.
    pub fn with_buffers(self, buffers: BufferBudget) -> Self {
        Self { buffers, ..self }
    }

    /// Creates a bucket.
    ///
    /// # Errors
    ///
    /// When it exists, the name is not allowed, or the catalog fails.
    pub async fn bucket_create(&self, bucket: &str) -> Result<Bucket, Error> {
        let record = self.catalog.bucket_create(bucket).await?;
        Ok(Bucket::new(bucket.to_owned(), &record))
    }

    /// Returns a bucket.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn bucket_get(&self, bucket: &str) -> Result<Bucket, Error> {
        let record = self.bucket_find(bucket, Read::Cached).await?;
        Ok(Bucket::new(bucket.to_owned(), &record))
    }

    /// Returns all buckets, in the order of their names.
    ///
    /// # Errors
    ///
    /// When the catalog fails.
    pub async fn bucket_list(&self) -> Result<Vec<Bucket>, Error> {
        let buckets = self.catalog.bucket_list().await?;
        Ok(buckets.into_iter().map(|(name, record)| Bucket::new(name, &record)).collect())
    }

    /// Deletes a bucket.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, it has objects or uploads, or the catalog fails.
    pub async fn bucket_delete(&self, bucket: &str) -> Result<(), Error> {
        Ok(self.catalog.bucket_delete(bucket).await?)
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
