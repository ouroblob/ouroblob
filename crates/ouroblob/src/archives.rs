use std::cell::RefCell;
use std::collections::HashMap;

use ouroblob_archive::Archive;
use ouroblob_archive::Bucket;
use ouroblob_archive::BucketOptions;
use ouroblob_archive::Error as ArchiveError;
use ouroblob_catalog::ArchivePlace;
use ouroblob_catalog::ArchiveRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_types::ShelfId;

use crate::objects::Client;
use crate::objects::Error;

/// The archives that this client may read.
#[derive(Debug, Default)]
pub(crate) struct Archives {
    buckets: RefCell<Vec<(ArchivePlace, Bucket)>>,
    /// Those that were used. What a shelf is never changes.
    used: RefCell<HashMap<ShelfId, Archive>>,
}

impl<C: Catalog, K: Cluster> Client<C, K> {
    /// Reads objects also from the archive that is in this bucket, where the names of all its
    /// objects start with `prefix`. Each call adds one more, also to all clones, or replaces the
    /// one in the same place, as with a new key.
    ///
    /// While an archive is away, whoever reads from it waits as long as the options allow.
    ///
    /// # Errors
    ///
    /// When the options make no sense. Nobody has asked the server yet.
    pub async fn with_archive(self, options: BucketOptions, prefix: &str) -> Result<Self, Error> {
        let (name, prefix) = (options.bucket.clone(), prefix.to_owned());
        let bucket = Bucket::new(options).await?;
        let place = ArchivePlace { endpoint: bucket.endpoint().to_owned(), bucket: name, prefix };
        let mut buckets = self.archives.buckets.borrow_mut();
        buckets.retain(|(known, _)| *known != place);
        buckets.push((place, bucket));
        drop(buckets);
        self.archives.used.take();
        Ok(self)
    }
}

impl Archives {
    /// Returns the archive that is this shelf, if it is one.
    pub(crate) async fn find<C: Catalog>(
        &self,
        catalog: &C,
        shelf: ShelfId,
    ) -> Result<Option<Archive>, Error> {
        if let Some(archive) = self.used.borrow().get(&shelf) {
            return Ok(Some(archive.clone()));
        }
        let Some(record) = catalog.archive_find(shelf, Read::Cached).await? else { return Ok(None) };
        let ArchiveRecord { uuid, place, .. } = record;
        let buckets = self.buckets.borrow();
        let bucket = buckets.iter().find(|(known, _)| *known == place).map(|(_, bucket)| bucket.clone());
        let no_key = || {
            let ArchivePlace { endpoint, bucket, prefix } = &place;
            ArchiveError::Options(format!("no key for bucket {bucket} at {endpoint} with prefix {prefix:?}"))
        };
        let archive = Archive::new(bucket.ok_or_else(no_key)?, &place.prefix, uuid);
        self.used.borrow_mut().insert(shelf, archive.clone());
        Ok(Some(archive))
    }
}
