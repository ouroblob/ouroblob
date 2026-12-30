use super::*;

async fn store() -> MemoryStore {
    let store = MemoryStore::new();
    store.bucket_create("bucket").await.expect("makes the bucket");
    store
}

async fn write(
    store: &MemoryStore,
    name: &str,
    pieces: &[&'static str],
    condition: Option<Condition>,
) -> Result<Object, StoreError> {
    let options = WriterOptions { condition, ..Default::default() };
    let mut writer = store.object_writer("bucket", name, options).await?;
    for piece in pieces {
        writer.write(Bytes::from_static(piece.as_bytes())).await?;
    }
    writer.close(pieces.concat(), None).await
}

async fn read(store: &MemoryStore, name: &str, range: Option<Range>) -> Result<String, StoreError> {
    let mut reader = store.object_reader("bucket", name, range).await?;
    let mut data = Vec::new();
    while let Some(piece) = reader.read().await? {
        data.extend_from_slice(&piece);
    }
    Ok(String::from_utf8(data).expect("the text that was written"))
}

/// Lists names and common prefixes, page by page.
async fn list(store: &MemoryStore, prefix: &str, delimiter: Option<&str>, limit: usize) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    let mut after = None;
    loop {
        let page =
            store.object_list("bucket", prefix, delimiter, after.as_deref(), limit).await.expect("lists");
        let names = page.objects.into_iter().map(|object| object.name);
        let mut names: Vec<_> = names.chain(page.prefixes).collect();
        names.sort();
        pages.push(names);
        after = page.next;
        if after.is_none() {
            return pages;
        }
    }
}

#[compio::test]
async fn test_a_range_is_read_across_pieces() {
    let store = store().await;
    write(&store, "a", &["012", "", "345", "678"], None).await.expect("writes");
    for (range, expected) in [
        (None, "012345678"),
        (Some(Range::Between(2, 6)), "23456"),
        (Some(Range::Between(3, 5)), "345"),
        (Some(Range::From(8)), "8"),
    ] {
        assert_eq!(read(&store, "a", range).await.expect("reads"), expected);
    }
    assert!(matches!(read(&store, "a", Some(Range::From(9))).await, Err(StoreError::OutsideRange)));
}

#[compio::test]
async fn test_only_a_closed_object_exists() {
    let store = store().await;
    let mut writer = store.object_writer("bucket", "a", WriterOptions::default()).await.expect("opens");
    writer.write(Bytes::from_static(b"1")).await.expect("writes");
    drop(writer);
    assert!(matches!(store.object_head("bucket", "a").await, Err(StoreError::NoObject)));
}

#[compio::test]
async fn test_conditions_are_checked_when_it_closes() {
    let store = store().await;
    let etag = |etag: &str| Some(Condition::Etag(etag.to_owned()));
    assert!(matches!(write(&store, "a", &["1"], etag("1")).await, Err(StoreError::NoObject)));
    write(&store, "a", &["1"], Some(Condition::Absent)).await.expect("there is none");
    assert!(matches!(
        write(&store, "a", &["2"], Some(Condition::Absent)).await,
        Err(StoreError::ConditionFailed)
    ));
    assert!(matches!(write(&store, "a", &["2"], etag("2")).await, Err(StoreError::ConditionFailed)));
    write(&store, "a", &["2"], etag("1")).await.expect("it has this etag");
}

#[compio::test]
async fn test_lists_have_each_name_or_prefix_once() {
    let store = store().await;
    for name in ["a", "b/1", "b/2", "b/c/3", "b0", "c/4"] {
        write(&store, name, &[], None).await.expect("writes");
    }
    assert_eq!(list(&store, "", Some("/"), 1).await, [["a"], ["b/"], ["b0"], ["c/"]]);
    assert_eq!(list(&store, "b/", Some("/"), 2).await, [vec!["b/1", "b/2"], vec!["b/c/"]]);
    assert_eq!(list(&store, "b", None, 4).await, [["b/1", "b/2", "b/c/3", "b0"]]);
    assert_eq!(list(&store, "d", None, 4).await, [[""; 0]]);
    // Not the prefix itself, but a name below it
    let page = store.object_list("bucket", "", Some("/"), Some("b/1"), 9).await.expect("lists");
    assert_eq!(page.prefixes, ["b/", "c/"]);
}

#[compio::test]
async fn test_an_upload_becomes_an_object_once() {
    let store = store().await;
    let id = store.upload_create("bucket", "a", WriterOptions::default()).await.expect("creates");
    let upload = Upload { bucket: "bucket".into(), name: "a".into(), id };
    for (number, data) in [(2, "old"), (2, "two"), (1, "one")] {
        let mut writer = store.upload_writer(&upload, number).await.expect("opens");
        writer.write(Bytes::from_static(data.as_bytes())).await.expect("writes");
        writer.close(data.to_owned(), Some(data.to_owned())).await.expect("closes");
    }
    assert!(matches!(store.bucket_delete("bucket").await, Err(StoreError::BucketNotEmpty)));
    let part = |number, etag: &str| PartId { number, etag: etag.to_owned() };
    let wrong = store.upload_complete(&upload, &[part(2, "old")], "e".into(), None, None).await;
    assert!(matches!(wrong, Err(StoreError::NoPart)));
    let parts = [part(1, "one"), part(2, "two")];
    store.upload_complete(&upload, &parts, "e".into(), None, None).await.expect("completes");
    assert_eq!(read(&store, "a", None).await.expect("reads"), "onetwo");
    assert!(matches!(store.upload_abort(&upload).await, Err(StoreError::NoUpload)));
}
