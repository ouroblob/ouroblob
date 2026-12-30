//! What every implementation must do with uploads. `catalog_tests!` runs all of it
//! on one.

use super::*;
use crate::Catalog;
use crate::Chunk;
use crate::ChunkOwner;
use crate::NewPart;
use crate::Read;
use crate::catalog::tests::Store;
use crate::catalog::tests::chunk;
use crate::catalog::tests::etag;
use crate::catalog::tests::etag_of;
use crate::catalog::tests::new_bucket;
use crate::catalog::tests::object;

/// Returns a part whose etag and data have this number.
pub(crate) fn part(number: u64) -> NewPart {
    NewPart {
        size: number,
        etag: number.to_string(),
        checksum: Some("c".into()),
        chunks: vec![chunk(number)],
    }
}

/// Starts an upload, and writes parts with these numbers and data.
pub(crate) async fn start(catalog: &impl Catalog, bucket: &str, name: &str, parts: &[(u32, u64)]) -> Uuid {
    let upload = catalog.upload_create(bucket, name, new_upload()).await.expect("starts it");
    for (number, data) in parts {
        catalog.part_commit(bucket, name, upload, *number, part(*data)).await.expect("writes it");
    }
    upload
}

fn new_upload() -> NewUpload {
    let headers = |value: &str| [("k".to_owned(), value.to_owned())].into();
    NewUpload { headers: headers("h"), metadata: headers("m") }
}

/// Completes an upload with these parts.
pub(crate) async fn complete(
    catalog: &impl Catalog,
    bucket: &str,
    name: &str,
    upload: Uuid,
    parts: &[(u32, u64)],
) -> Result<Option<ObjectRecord>, Error> {
    let parts: Vec<_> = parts.iter().map(|(number, data)| (*number, data.to_string())).collect();
    catalog
        .upload_complete(bucket, name, upload, &parts, "whole".into(), Some("sum".into()), Condition::None)
        .await
}

/// Returns the chunks of an object, if it is there. All of its parts have to be.
pub(crate) async fn read(catalog: &impl Catalog, bucket: &str, name: &str) -> Option<Vec<Chunk>> {
    let object = catalog.object_get(bucket, name, Read::Fresh).await.expect("reads it")?;
    let (upload, parts) = match object.contents {
        Contents::Chunks(chunks) => return Some(chunks),
        Contents::Parts { upload, parts } => (upload, parts),
    };
    let mut chunks = Vec::new();
    for part in parts {
        let found = catalog.part_get(upload, &part, Read::Fresh).await.expect("reads it");
        let found = found.unwrap_or_else(|| panic!("part {part:?} is missing")).part;
        assert_eq!((found.size, &found.etag), (part.size, &part.etag));
        for chunk in &found.chunks {
            let owner = ChunkOwner::part(upload, part.number).expect("a good number");
            assert!(catalog.chunk_is_used(&owner, chunk.offsets[0]).await.expect("looks"));
        }
        chunks.extend(found.chunks);
    }
    Some(chunks)
}

/// Returns whether the upload still has this data in the part with this number.
async fn is_used(catalog: &impl Catalog, upload: Uuid, number: u32, data: u64) -> bool {
    let owner = ChunkOwner::part(upload, number).expect("a good number");
    catalog.chunk_is_used(&owner, chunk(data).offsets[0]).await.expect("looks")
}

fn assert_no_upload<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(matches!(result, Err(Error::NoSuchUpload { .. })), "{result:?}");
}

pub(crate) async fn test_an_object_is_made_from_the_parts_of_an_upload(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    catalog.object_commit(&bucket, "a/b", object(1), Condition::None).await.expect("writes it");
    let upload = start(&catalog, &bucket, "a/b", &[(5, 50), (2, 20), (5, 51), (9, 90)]).await;
    let found = catalog.upload_get(&bucket, "a/b", upload).await.expect("reads it").expect("is there");
    assert_eq!(found.upload, new_upload());
    let list = async |after, limit| {
        let parts = catalog.part_list(&bucket, "a/b", upload, after, limit).await.expect("lists them");
        parts.into_iter().map(|(number, found)| (number, found.part)).collect::<Vec<_>>()
    };
    assert_eq!(list(0, 10).await, [(2, part(20)), (5, part(51)), (9, part(90))]);
    assert_eq!(list(2, 1).await, [(5, part(51))]);
    assert_eq!(etag_of(&catalog, &bucket, "a/b", Read::Fresh).await, etag_text(1));

    let replaced = complete(&catalog, &bucket, "a/b", upload, &[(2, 20), (5, 51)]).await;
    assert_eq!(etag(replaced.expect("completes it")), etag_text(1));
    let made = catalog.object_get(&bucket, "a/b", Read::Cached).await.expect("reads it").expect("is there");
    assert_eq!((made.size, made.etag, made.checksum), (71, "whole".to_owned(), Some("sum".to_owned())));
    assert_eq!((made.headers, made.metadata), (found.upload.headers, found.upload.metadata));
    assert_eq!(read(&catalog, &bucket, "a/b").await, Some(vec![chunk(20), chunk(51)]));
    assert_eq!(catalog.upload_get(&bucket, "a/b", upload).await.expect("reads it"), None);
    assert!(!is_used(&catalog, upload, 9, 90).await, "the object doesn't have it");

    let again = complete(&catalog, &bucket, "a/b", upload, &[(2, 20), (5, 51)]).await;
    assert_eq!(again.expect("it is completed"), None);
    assert_no_upload(catalog.part_commit(&bucket, "a/b", upload, 1, part(1)).await);
    assert_no_upload(catalog.part_list(&bucket, "a/b", upload, 0, 10).await);
    assert_no_upload(catalog.upload_abort(&bucket, "a/b", upload).await);
}

fn etag_text(number: u64) -> Option<String> {
    Some(number.to_string())
}

pub(crate) async fn test_an_upload_is_completed_only_with_the_right_parts(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let upload = start(&catalog, &bucket, "a", &[(1, 10), (2, 20), (3, 30)]).await;
    for parts in [&[][..], &[(2, 20), (1, 10)], &[(1, 10), (1, 10)]] {
        let result = complete(&catalog, &bucket, "a", upload, parts).await;
        assert!(matches!(result, Err(Error::InvalidPartOrder)), "{result:?}");
    }
    for (parts, wrong) in [(&[(1, 10), (4, 40)], 4), (&[(1, 10), (2, 30)], 2)] {
        let result = complete(&catalog, &bucket, "a", upload, parts).await;
        assert!(matches!(result, Err(Error::InvalidPart { number }) if number == wrong), "{result:?}");
    }
    let result = complete(&catalog, &bucket, "a", upload, &[(1, 10), (10_001, 20)]).await;
    assert!(matches!(result, Err(Error::InvalidPartNumber { number: 10_001 })), "{result:?}");
    let parts = [(1, "10".to_owned())];
    let condition = Condition::IfMatch("1");
    let result = catalog
        .upload_complete(&bucket, "a", upload, &parts, "whole".into(), Some("sum".into()), condition)
        .await;
    assert!(matches!(result, Err(Error::ConditionFailed { found: None })), "{result:?}");
    assert_no_upload(complete(&catalog, &bucket, "b", upload, &[(1, 10)]).await);
    assert_eq!(read(&catalog, &bucket, "a").await, None);

    // The upload is as it was, so a part can still be replaced
    catalog.part_commit(&bucket, "a", upload, 1, part(11)).await.expect("writes it");
    let result = complete(&catalog, &bucket, "a", upload, &[(1, 10)]).await;
    assert!(matches!(result, Err(Error::InvalidPart { number: 1 })), "{result:?}");
    complete(&catalog, &bucket, "a", upload, &[(1, 11), (3, 30)]).await.expect("completes it");
    assert_eq!(read(&catalog, &bucket, "a").await, Some(vec![chunk(11), chunk(30)]));
    assert!(!is_used(&catalog, upload, 1, 10).await, "it was replaced");
}

pub(crate) async fn test_the_parts_go_with_the_upload_or_the_object(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let aborted = start(&catalog, &bucket, "a", &[(1, 10)]).await;
    assert!(is_used(&catalog, aborted, 1, 10).await);
    catalog.upload_abort(&bucket, "a", aborted).await.expect("aborts it");
    assert!(!is_used(&catalog, aborted, 1, 10).await);
    assert_no_upload(catalog.upload_abort(&bucket, "a", aborted).await);
    assert_no_upload(complete(&catalog, &bucket, "a", aborted, &[(1, 10)]).await);

    let mut before: Option<Uuid> = None;
    for data in [20, 30] {
        let upload = start(&catalog, &bucket, "a", &[(1, data)]).await;
        complete(&catalog, &bucket, "a", upload, &[(1, data)]).await.expect("completes it");
        assert_eq!(read(&catalog, &bucket, "a").await, Some(vec![chunk(data)]));
        if let Some(before) = before {
            assert!(!is_used(&catalog, before, 1, 20).await, "its object was replaced");
        }
        before = Some(upload);
    }
    let made = catalog.object_delete(&bucket, "a", None).await.expect("deletes it").expect("it was there");
    let Contents::Parts { upload, parts } = made.contents else { panic!("it is from an upload") };
    assert!(!is_used(&catalog, upload, 1, 30).await);
    assert_eq!(catalog.part_get(upload, &parts[0], Read::Cached).await.expect("reads it"), None);
}
