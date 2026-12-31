//! What every implementation must do with uploads. `catalog_tests!` runs all of it
//! on one.

use std::time::Duration;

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
use crate::catalog::tests::race;

/// Returns a part whose etag and data have this number.
pub(crate) fn part(number: u64) -> NewPart {
    NewPart {
        size: number,
        etag: number.to_string(),
        checksum: Some("c".into()),
        chunks: vec![chunk(number)],
        started: None,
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
    NewUpload { headers: headers("h"), metadata: headers("m"), tags: headers("t") }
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

    let find = async |parts: &[(u32, u64)]| {
        let parts: Vec<_> = parts.iter().map(|(number, data)| (*number, data.to_string())).collect();
        let found = catalog.upload_parts(&bucket, "a/b", upload, &parts).await;
        found.map(|found| found.into_iter().map(|found| found.part).collect::<Vec<_>>())
    };
    assert_eq!(find(&[(2, 20), (5, 51)]).await.expect("finds them"), [part(20), part(51)]);
    let result = find(&[(2, 20), (5, 50)]).await;
    assert!(matches!(result, Err(Error::InvalidPart { number: 5 })), "{result:?}");

    let replaced = complete(&catalog, &bucket, "a/b", upload, &[(2, 20), (5, 51)]).await;
    assert_eq!(etag(replaced.expect("completes it")), etag_text(1));
    let made = catalog.object_get(&bucket, "a/b", Read::Cached).await.expect("reads it").expect("is there");
    assert_eq!((made.size, made.etag, made.checksum), (71, "whole".to_owned(), Some("sum".to_owned())));
    let given = found.upload;
    assert_eq!((made.headers, made.metadata, made.tags), (given.headers, given.metadata, given.tags));
    assert_eq!(read(&catalog, &bucket, "a/b").await, Some(vec![chunk(20), chunk(51)]));
    assert_eq!(catalog.upload_get(&bucket, "a/b", upload).await.expect("reads it"), None);
    assert!(!is_used(&catalog, upload, 9, 90).await, "the object doesn't have it");

    let again = complete(&catalog, &bucket, "a/b", upload, &[(2, 20), (5, 51)]).await;
    assert_eq!(again.expect("it is completed"), None);
    assert_eq!(find(&[(2, 20), (5, 51)]).await.expect("the object has them"), [part(20), part(51)]);
    assert_no_upload(catalog.part_commit(&bucket, "a/b", upload, 1, part(1)).await);
    assert_no_upload(catalog.part_list(&bucket, "a/b", upload, 0, 10).await);
    assert_no_upload(catalog.upload_abort(&bucket, "a/b", upload).await);
    catalog.object_delete(&bucket, "a/b", None).await.expect("deletes it");
    assert_no_upload(find(&[(2, 20)]).await);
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

pub(crate) async fn test_uploads_are_listed_until_they_end(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let mut started = Vec::new();
    for name in ["a", "a", "a/b", "a:", "b", "a-"] {
        started.push((name.to_owned(), start(&catalog, &bucket, name, &[(1, 1)]).await));
    }
    let list = async |prefix: &str, after: Option<&(String, Uuid)>, limit| {
        let after = after.map(|(name, id)| (name.as_str(), Some(*id)));
        let uploads = catalog.upload_list(&bucket, prefix, after, limit).await.expect("lists them");
        uploads.into_iter().map(|upload| (upload.name, upload.id)).collect::<Vec<_>>()
    };
    let all = list("", None, 10).await;
    for (prefix, count) in [("", 6), ("a", 5), ("a/", 1), ("a:", 1), ("c", 0)] {
        let mut expected = started.clone();
        expected.retain(|(name, _)| name.starts_with(prefix));
        assert_eq!(expected.len(), count);
        let mut found = Vec::new();
        while let next = list(prefix, found.last(), 2).await
            && !next.is_empty()
        {
            found.extend(next);
        }
        assert!(all.iter().filter(|upload| expected.contains(upload)).eq(&found), "{prefix:?}: {found:?}");
        assert_eq!(found.len(), count);
    }
    // Some with longer names come before those of `a`
    let after = async |name| {
        let uploads = catalog.upload_list(&bucket, "", Some((name, None)), 10).await.expect("lists them");
        uploads.into_iter().map(|upload| upload.name).collect::<Vec<_>>()
    };
    assert_eq!(after("a").await, ["a-", "a/b", "a:", "b"]);
    let rest = after("a:").await;
    assert!(rest.ends_with(&["b".to_owned()]) && !rest.contains(&"a:".to_owned()), "{rest:?}");
    assert_eq!(after("0").await.len(), 6);
    complete(&catalog, &bucket, "a/b", started[2].1, &[(1, 1)]).await.expect("completes it");
    catalog.upload_abort(&bucket, "b", started[4].1).await.expect("aborts it");
    assert_eq!(list("", None, 10).await.len(), 4);
}

pub(crate) async fn test_an_object_has_all_its_parts_whatever_happens_at_once(store: &impl Store) {
    let catalogs = [store.join().await, store.join().await];
    let bucket = new_bucket(store, &catalogs[0]).await;
    for round in 0..40_u64 {
        let upload = start(&catalogs[0], &bucket, "a", &[(1, 10), (2, 20)]).await;
        let of = bucket.clone();
        let done = race(&catalogs, 4, async move |catalog, number| {
            compio::time::sleep(Duration::from_micros((round * number * 37) % 1500)).await;
            match (number, round % 4) {
                (1 | 2, _) => complete(&catalog, &of, "a", upload, &[(1, 10), (2, 20)]).await.map(|_| ()),
                (3, 0) => catalog.upload_abort(&of, "a", upload).await,
                (3, 1) => catalog.part_commit(&of, "a", upload, 2, part(21)).await,
                (3, 2) => catalog.object_delete(&of, "a", None).await.map(|_| ()),
                (3, _) => catalog.object_commit(&of, "a", object(1), Condition::None).await.map(|_| ()),
                _ => catalog.part_commit(&of, "a", upload, 3, part(30)).await,
            }
        });
        let done: Vec<_> = done.await;
        for result in &done {
            let known =
                matches!(result, Ok(()) | Err(Error::NoSuchUpload { .. } | Error::InvalidPart { number: 2 }));
            // It can't know what has become of the other one if the object has changed
            let is_unsure = round % 4 > 1 && matches!(result, Err(Error::Busy));
            assert!(known || is_unsure, "{result:?}");
        }
        let found = read(&catalogs[1], &bucket, "a").await;
        let made = vec![chunk(10), chunk(20)];
        match round % 4 {
            // Both can work if the object is written just when the upload is aborted
            0 => {
                assert_eq!(found.is_some(), done[..2].iter().any(Result::is_ok), "{done:?} {found:?}");
                assert!(done[2].is_ok() || found.is_some(), "{done:?}");
            }
            1 if done[0].is_ok() || done[1].is_ok() => assert_eq!(found, Some(made)),
            3 => assert!(found == Some(made) || found == Some(object(1).chunks), "{found:?}"),
            _ => {}
        }
        catalogs[0].object_delete(&bucket, "a", None).await.expect("deletes it");
        _ = catalogs[0].upload_abort(&bucket, "a", upload).await;
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_an_upload_has_tags_only_once_no_older_version_runs() {
    let catalog = crate::MemoryCatalog::new(ouroblob_meta::MemoryStore::new().connect());
    catalog.bucket_create("photos").await.expect("creates it");
    let tags = crate::Headers::from([("a".to_owned(), "1".to_owned())]);
    let create = async |tags| {
        let upload = NewUpload { tags, ..NewUpload::default() };
        catalog.upload_create("photos", "a", upload).await
    };
    create(tags.clone()).await.expect("a new cluster has the new format");
    catalog.store.config_set(CLUSTER_FORMAT, 1).await.expect("works");
    let result = create(tags).await;
    assert!(matches!(result, Err(Error::NotUpgraded)), "{result:?}");
    create(crate::Headers::new()).await.expect("they all know this");
}
