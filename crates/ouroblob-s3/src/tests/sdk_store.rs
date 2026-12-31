use ouroblob_catalog::Catalog;
use ouroblob_catalog::Condition as CatalogCondition;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::NewObject;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::MetaCache;

use super::*;
use crate::ObjectReader;
use crate::Writer;

/// A client without nodes, so that all its objects are empty. It has methods with the same
/// names itself.
async fn store() -> impl Store {
    let meta = MemoryStore::new().connect();
    let store = Client::new(MemoryCatalog::new(meta.clone()), meta, "");
    Store::bucket_create(&store, "bucket").await.expect("makes the bucket");
    store
}

async fn put(store: &impl Store, name: &str, condition: Option<Condition>) -> Result<Object, StoreError> {
    let headers = [("content-type".to_owned(), "a/b".to_owned())].into();
    let options = WriterOptions { headers, condition, ..Default::default() };
    let writer = store.object_writer("bucket", name, options).await?;
    writer.close("etag".to_owned(), Some("CRC32:AAAAAA==".to_owned())).await
}

#[compio::test]
async fn test_buckets() {
    let store = store().await;
    assert!(matches!(store.bucket_create("bucket").await, Err(StoreError::BucketExists)));
    assert!(matches!(store.bucket_get("other").await, Err(StoreError::NoBucket)));
    let buckets = store.bucket_list().await.expect("lists them");
    assert_eq!(buckets.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(), ["bucket"]);
    put(&store, "a", None).await.expect("writes it");
    assert!(matches!(store.bucket_delete("bucket").await, Err(StoreError::BucketNotEmpty)));
    store.object_delete("bucket", "a", None).await.expect("deletes it");
    store.bucket_delete("bucket").await.expect("deletes it");
}

#[compio::test]
async fn test_objects() {
    let store = store().await;
    let etag = |etag: &str| Some(Condition::Etag(etag.to_owned()));
    assert!(matches!(put(&store, "a", etag("etag")).await, Err(StoreError::NoObject)));
    let written = put(&store, "a", Some(Condition::Absent)).await.expect("writes it");
    assert!(matches!(put(&store, "a", Some(Condition::Absent)).await, Err(StoreError::ConditionFailed)));
    assert!(matches!(put(&store, "a", etag("other")).await, Err(StoreError::ConditionFailed)));
    let missing = store.object_delete("bucket", "none", Some("other")).await;
    assert!(matches!(missing, Err(StoreError::NoObject)));
    let missing = store.object_delete("other", "a", Some("other")).await;
    assert!(matches!(missing, Err(StoreError::NoBucket)));
    let kept = store.object_delete("bucket", "a", Some("other")).await;
    assert!(matches!(kept, Err(StoreError::ConditionFailed)));
    let object = store.object_head("bucket", "a").await.expect("finds it");
    assert_eq!((&object.etag, &object.checksum), (&written.etag, &written.checksum));
    assert_eq!(object.headers["content-type"], "a/b");
    let mut reader = store.object_reader("bucket", "a", None).await.expect("opens it");
    assert_eq!(reader.object(), &object);
    assert_eq!(reader.read().await.expect("reads it"), None);
    let range = store.object_reader("bucket", "a", Some(Range::From(0))).await;
    assert!(matches!(range, Err(StoreError::OutsideRange)));
    assert!(matches!(store.object_head("bucket", "b").await, Err(StoreError::NoObject)));
}

#[compio::test]
async fn test_lists() {
    let store = store().await;
    for name in ["a", "b/1", "b/2", "c"] {
        put(&store, name, None).await.expect("writes it");
    }
    let page = store.object_list("bucket", "", Some("/"), Some("a"), 1).await.expect("lists them");
    assert_eq!((page.objects, page.prefixes, page.next.as_deref()), (vec![], vec!["b/".into()], Some("b/")));
    let page = store.object_list("bucket", "", Some("/"), Some("b/"), 1).await.expect("lists them");
    assert_eq!((page.objects[0].name.as_str(), page.next), ("c", None));
}

#[compio::test]
async fn test_uploads() {
    let store = store().await;
    let mut uploads = Vec::new();
    for name in ["a", "a", "b"] {
        let id = store.upload_create("bucket", name, WriterOptions::default()).await.expect("creates it");
        uploads.push(Upload { bucket: "bucket".into(), name: name.into(), id });
    }
    let page = store.upload_list("bucket", "", None, 1).await.expect("lists them");
    assert_eq!((page.uploads.len(), page.more), (1, true));
    let after = Some((page.uploads[0].name.as_str(), Some(page.uploads[0].id.as_str())));
    let page = store.upload_list("bucket", "", after, 2).await.expect("lists them");
    assert_eq!((page.uploads.len(), page.more), (2, false));
    let page = store.upload_list("bucket", "", Some(("a", None)), 2).await.expect("lists them");
    assert_eq!((page.uploads.len(), page.uploads[0].name.as_str()), (1, "b"));

    for number in [1, 2] {
        let writer = store.upload_writer(&uploads[0], number).await.expect("opens it");
        writer.close(number.to_string(), None).await.expect("closes it");
    }
    let page = store.part_list(&uploads[0], 0, 1).await.expect("lists them");
    assert_eq!((page.parts[0].number, page.more), (1, true));
    let part = |etag: &str| [PartId { number: 1, etag: etag.into() }];
    let wrong = store.upload_complete(&uploads[0], &part("2"), "e".into(), None, None).await;
    assert!(matches!(wrong, Err(StoreError::NoPart)));
    let sum = Some("CRC32:AAAAAA==".to_owned());
    let done = store.upload_complete(&uploads[0], &part("1"), "e".into(), sum.clone(), None).await;
    assert_eq!(done.expect("completes it").checksum, sum);
    let unknown = Upload { id: "x".into(), ..uploads[1].clone() };
    assert!(matches!(store.upload_abort(&unknown).await, Err(StoreError::NoUpload)));
    store.upload_abort(&uploads[1]).await.expect("aborts it");
}

#[compio::test]
async fn test_uploads_of_longer_names_are_listed_after_a_name() {
    let store = store().await;
    for name in ["a", "a-b", "a/b", "b"] {
        store.upload_create("bucket", name, WriterOptions::default()).await.expect("creates it");
    }
    let page = store.upload_list("bucket", "", Some(("a", None)), 9).await.expect("lists them");
    let names: Vec<_> = page.uploads.iter().map(|upload| upload.name.as_str()).collect();
    assert_eq!(names, ["a-b", "a/b", "b"]);
}

#[compio::test]
async fn test_a_request_is_not_refused_by_what_the_gateway_remembers() {
    let shared = MemoryStore::new();
    let other = MemoryCatalog::new(shared.connect());
    other.bucket_create("bucket").await.expect("creates it");
    // It never hears of what others write
    let open = async move || {
        let meta = shared.connect_with(MetaCache::new(100_000));
        Ok(Client::new(MemoryCatalog::new(meta.clone()), meta, ""))
    };
    let gateway = crate::client::Client::start_on(open, |_| {}).await;
    let etag = |answer: crate::client::Answer| (answer.status, answer.header("etag").map(str::to_owned));
    let mut last = String::new();
    for (number, method) in ["GET", "HEAD", "PUT"].into_iter().enumerate() {
        let next = format!("{number:032}");
        let object = NewObject { etag: next.clone(), ..NewObject::default() };
        other.object_commit("bucket", "a", object, CatalogCondition::None).await.expect("writes it");
        let quoted = format!("\"{next}\"");
        if !last.is_empty() {
            let found = etag(gateway.send("GET", "/bucket/a", &[], ""));
            assert_eq!(found, (200, Some(format!("\"{last}\""))), "it hasn't heard of the new one");
        }
        let answer = match method {
            "PUT" => {
                let source = [("x-amz-copy-source", "/bucket/a"), ("x-amz-copy-source-if-match", &quoted)];
                gateway.send("PUT", "/bucket/b", &source, "")
            }
            _ => gateway.send(method, "/bucket/a", &[("if-match", &quoted)], ""),
        };
        assert_eq!(answer.status, 200, "{method}: {}", answer.body);
        assert_eq!(etag(gateway.send("GET", "/bucket/a", &[], "")), (200, Some(quoted)));
        last = next;
    }
    let refused = gateway.send("GET", "/bucket/a", &[("if-match", "\"other\"")], "");
    assert_eq!(refused.status, 412);
}
