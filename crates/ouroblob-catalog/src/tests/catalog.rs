//! What every implementation must do. `catalog_tests!` runs all of it on one.

use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;
use crate::Chunk;
use crate::Headers;

/// A store that processes can join.
pub(crate) trait Store {
    type Catalog: Catalog + Clone + 'static;

    /// Starts a process.
    async fn join(&self) -> Self::Catalog;

    /// Returns a number that no other test on the store uses.
    fn unique(&self) -> u64;
}

macro_rules! catalog_tests {
    ($store:expr, $(#[$attr:meta])+) => {
        crate::catalog::tests::catalog_tests! { @each catalog, $store, { $(#[$attr])+ },
            test_a_bucket_is_there_from_its_creation_to_its_deletion
            test_a_bucket_with_anything_in_it_is_not_deleted
        }
    };
    (@each $module:ident, $store:expr, $attrs:tt, $($name:ident)+) => {
        $(crate::catalog::tests::catalog_tests! { @one $module, $store, $attrs, $name })+
    };
    (@one $module:ident, $store:expr, { $(#[$attr:meta])+ }, $name:ident) => {
        $(#[$attr])+
        async fn $name() {
            crate::$module::tests::$name(&$store).await;
        }
    };
}
pub(crate) use catalog_tests;

/// Creates a bucket that no other test uses.
pub(crate) async fn new_bucket(store: &impl Store, catalog: &impl Catalog) -> String {
    let bucket = format!("test-{}", store.unique());
    catalog.bucket_create(&bucket).await.expect("creates it");
    bucket
}

pub(crate) fn chunk(number: u64) -> Chunk {
    let offset = |shelf| Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(number), position: 4 };
    Chunk { length: 5, offsets: vec![offset(1), offset(2)] }
}

/// Returns an object whose etag and data have this number.
pub(crate) fn object(number: u64) -> NewObject {
    let headers = Headers::from([("content-type".into(), "text/plain".into())]);
    let metadata = Headers::from([("number".into(), number.to_string())]);
    NewObject {
        size: 5,
        etag: number.to_string(),
        checksum: Some("c".into()),
        headers,
        metadata,
        chunks: vec![chunk(number)],
    }
}

fn assert_no_bucket<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(matches!(result, Err(Error::NoSuchBucket { .. })), "{result:?}");
}

pub(crate) async fn test_a_bucket_is_there_from_its_creation_to_its_deletion(store: &impl Store) {
    let (first, second) = (store.join().await, store.join().await);
    let name = format!("test-{}", store.unique());
    let list = async || {
        let buckets = first.bucket_list().await.expect("lists them");
        assert!(buckets.is_sorted_by(|(a, _), (b, _)| a < b));
        buckets.into_iter().find(|(found, _)| *found == name).map(|(_, bucket)| bucket)
    };
    assert_eq!(list().await, None);
    assert_no_bucket(first.bucket_delete(&name).await);
    let bucket = first.bucket_create(&name).await.expect("creates it");
    assert_eq!(bucket.replicas, 3);
    assert_ne!(bucket.created_ms, 0);
    let result = second.bucket_create(&name).await;
    assert!(matches!(result, Err(Error::BucketExists { .. })), "{result:?}");
    assert_eq!(second.bucket_get(&name, Read::Fresh).await.expect("reads it").as_ref(), Some(&bucket));
    assert_eq!(list().await.as_ref(), Some(&bucket));

    second.bucket_delete(&name).await.expect("it is empty");
    assert_eq!(first.bucket_get(&name, Read::Fresh).await.expect("reads it"), None);
    assert_eq!(second.bucket_get(&name, Read::Cached).await.expect("reads it"), None);
    assert_eq!(list().await, None);
    let again = first.bucket_create(&name).await.expect("creates it");
    assert_ne!(again.id, bucket.id);
}

pub(crate) async fn test_a_bucket_with_anything_in_it_is_not_deleted(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let refused = async || {
        let result = catalog.bucket_delete(&bucket).await;
        assert!(matches!(result, Err(Error::BucketNotEmpty { .. })), "{result:?}");
    };
    catalog.object_commit(&bucket, "a/b", object(1), Condition::None).await.expect("writes it");
    refused().await;
    catalog.object_commit(&bucket, "c", object(2), Condition::None).await.expect("it can still be used");
    for name in ["a/b", "c"] {
        refused().await;
        catalog.object_delete(&bucket, name, None).await.expect("deletes it");
    }
    let upload = catalog.upload_create(&bucket, "a", NewUpload::default()).await.expect("starts it");
    refused().await;
    catalog.upload_abort(&bucket, "a", upload).await.expect("aborts it");
    catalog.bucket_delete(&bucket).await.expect("it is empty");
}
