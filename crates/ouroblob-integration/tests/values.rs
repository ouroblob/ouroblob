//! Values under the keys of users, on nodes that work.
#![cfg(compio_sim)]

use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob::Error;
use ouroblob::Ouroblob;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::MemoryNamespace;
use ouroblob_types::Uuid;

async fn open(scene: &ObjectScene) -> Ouroblob {
    let keys = MemoryNamespace::new(KeyOrder::Natural).connect("client");
    Ouroblob::new(scene.client.clone(), scene.store.connect(), keys, Uuid::from_u128(1))
}

#[compio_sim::test]
async fn test_values_of_any_size_are_read_as_they_were_put() {
    let scene = ObjectScene::start(4, 3).await;
    let ouroblob = open(&scene).await;
    // Nothing, a small one, some chunks, and more than the record of a key lists
    for (seed, size) in [(1, 0), (2, 5), (3, 20 << 20), (4, 140 << 20)] {
        let content = Content { seed, size };
        let pieces: Vec<_> = content.pieces(0..size).collect();
        let put = ouroblob.put("key", stream::iter(pieces)).attribute("size", size.to_string());
        let put = put.await.expect("the nodes work");
        let found = ouroblob.get("key").await.expect("the nodes work").expect("it is there");
        assert_eq!((found.record.size, &found.record.version), (size, &put.version));
        assert_eq!(found.record.attributes["size"], size.to_string());
        let (mut value, mut at) = (found.value, 0);
        while let Some(bytes) = value.try_next().await.expect("the nodes work") {
            let end = at + bytes.len() as u64;
            assert!(bytes == content.bytes(at..end), "it reads something else at {at}");
            at = end;
        }
        assert_eq!(at, size);
    }
}

#[compio_sim::test]
async fn test_a_key_is_put_and_deleted_only_on_its_condition() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    let first = ouroblob.put("a", "one").if_absent().await.expect("there is none");
    let again = ouroblob.put("a", "two").if_absent().await;
    assert!(matches!(again, Err(Error::Conflict { found: Some(found) }) if found == first.version));
    let second = ouroblob.put("a", "two").if_version(first.version.id).await.expect("it is there");
    let old = ouroblob.put("a", "three").if_version(first.version.id).await;
    assert!(matches!(old, Err(Error::Conflict { found: Some(found) }) if found == second.version));
    let range = ouroblob.get("a").range(1..9).await.expect("works").expect("it is there");
    assert_eq!(range.value.bytes().await.expect("works"), Bytes::from_static(b"wo"));

    ouroblob.put("b", "b").await.expect("works");
    let keys: Vec<_> = ouroblob.list("", "").try_collect().await.expect("works");
    assert_eq!(keys, ["a", "b"]);
    let mut scan = ouroblob.scan("a", "").limit(1);
    let found = scan.try_next().await.expect("works").expect("it is there");
    assert_eq!(found.value.bytes().await.expect("works"), Bytes::from_static(b"two"));
    assert!(scan.try_next().await.expect("works").is_none());

    let deleted = ouroblob.delete("a").if_version(first.version.id).await;
    assert!(matches!(deleted, Err(Error::Conflict { .. })));
    ouroblob.delete("a").if_version(second.version.id).await.expect("it is there");
    assert!(matches!(ouroblob.delete("a").await, Err(Error::NotFound)));
    assert!(ouroblob.head("a").await.expect("works").is_none());
    ouroblob.delete_range("", "").await.expect("works");
    assert!(ouroblob.get("b").await.expect("works").is_none());
}

#[compio_sim::test]
async fn test_keys_with_numbers_and_indexes_are_found() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    for (name, step) in [("tom", 1), ("kim", 5)] {
        let put = ouroblob.put("cat", name).sequence("cats", [step]).index("name", name);
        put.await.expect("works");
    }
    let last = ouroblob.head("cat-~").before().partition("cats").await.expect("works");
    assert_eq!(last.expect("it is there").key, "cat-00000000000000000006");
    let found = ouroblob.get("kim").by_index("name").await.expect("works").expect("it is there");
    assert_eq!(found.record.index_key.as_deref(), Some("kim"));
    assert_eq!(found.value.bytes().await.expect("works"), Bytes::from_static(b"kim"));
    let none = ouroblob.put("cat", "").sequence("cats", []).await;
    assert!(matches!(none, Err(Error::Invalid(_))));
    let ours = ouroblob.head("a").by_index("__ouroblob-pieces").await;
    assert!(matches!(ours, Err(Error::Invalid(_))));
}
