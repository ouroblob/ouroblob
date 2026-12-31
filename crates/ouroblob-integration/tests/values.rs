//! Values under the keys of users, on nodes that work.
#![cfg(compio_sim)]

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob::Error;
use ouroblob::Event;
use ouroblob::Grouped;
use ouroblob::Ouroblob;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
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

#[compio_sim::test]
async fn test_a_watcher_hears_of_all_that_is_there_and_all_that_happens() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    let old = ouroblob.put("a/1", "one").partition("p").await.expect("works").version;
    ouroblob.put("b", "other").await.expect("works");
    let mut events = ouroblob.watch("a/").prefix().with_current().await.expect("works");
    let put = |key: &str, version, size| Event::Put { key: key.to_owned(), version, size };
    assert_eq!(events.next().await, Some(put("a/1", old, 3)));
    assert_eq!(events.next().await, Some(Event::Current));

    let first = ouroblob.put("a/2", "two").attribute("a", "b").index("i", "x").await.expect("works").version;
    let new = ouroblob.update("a/2").remove_attribute("a").attribute("c", "d").await.expect("works").version;
    ouroblob.delete("b").await.expect("works");
    ouroblob.delete("a/2").if_version(new.id).await.expect("works");
    let mut next = events.next().await;
    // The first version may be gone by the time that it is looked up, and the second one, too
    for version in [first, new] {
        if next == Some(put("a/2", version, 3)) {
            next = events.next().await;
        }
    }
    assert_eq!(next, Some(Event::Delete { key: "a/2".to_owned() }));
}

#[compio_sim::test]
async fn test_an_update_changes_only_what_it_says() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    assert!(matches!(ouroblob.update("a").attribute("a", "b").await, Err(Error::NotFound)));
    let first = ouroblob.put("a", "one").attribute("a", "1").attribute("b", "2").index("i", "x").await;
    let first = first.expect("works").version;
    let update = ouroblob.update("a").remove_attribute("a").attribute("b", "3").attribute("c", "4");
    update.if_version(first.id).await.expect("works");
    let again = ouroblob.update("a").if_version(first.id).await;
    assert!(matches!(again, Err(Error::Conflict { found: Some(_) })));
    let found = ouroblob.get("x").by_index("i").await.expect("works").expect("it is there");
    let attributes: Vec<_> =
        found.record.attributes.iter().map(|(name, text)| format!("{name}{text}")).collect();
    assert_eq!((found.record.key.as_str(), attributes), ("a", vec!["b3".to_owned(), "c4".to_owned()]));
    assert_eq!(found.value.bytes().await.expect("works"), Bytes::from_static(b"one"));
}

#[compio_sim::test]
async fn test_a_list_jumps_over_groups() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    for key in ["a", "b/1", "b/2/x", "b/2/y", "b/3", "b/4/z", "c/1"] {
        ouroblob.put(key, "").await.expect("works");
    }
    let list = async |start, end, limit| {
        let list = ouroblob.list(start, end).limit(limit).group_by("/");
        let show = |found| match found {
            Grouped::One(key) => key,
            Grouped::Group(group) => format!("<{group}>"),
        };
        list.map_ok(show).try_collect::<Vec<_>>().await.expect("works")
    };
    assert_eq!(list("", "", 9).await, ["a", "<b/>", "<c/>"]);
    assert_eq!(list("b/", "b0", 9).await, ["b/1", "<b/2/>", "b/3", "<b/4/>"]);
    assert_eq!(list("b/", "b0", 2).await, ["b/1", "<b/2/>"]);
    assert_eq!(list("b/20", "b0", 9).await, ["b/3", "<b/4/>"]);
}

#[compio_sim::test]
async fn test_a_watcher_ends_once_its_client_is_closed() {
    let scene = ObjectScene::start(3, 3).await;
    let namespace = MemoryNamespace::new(KeyOrder::Natural);
    let open = |name| {
        let keys = namespace.connect(name);
        Ouroblob::new(scene.client.clone(), scene.store.connect(), keys, Uuid::from_u128(1))
    };
    let (one, other) = (open("one"), open("other"));
    let mut events = one.watch("").prefix().await.expect("works");
    let mut current = one.watch("").prefix().with_current().await.expect("works");
    one.close().await.expect("works");
    other.put("a", "1").await.expect("works");
    assert_eq!(events.next().await, None, "nobody can look it up any more");
    assert_eq!(current.next().await, None);
    assert!(matches!(one.put("b", "").await, Err(Error::Unavailable(_))));
    assert!(matches!(one.get("a").await, Err(Error::Unavailable(_))));
}

#[compio_sim::test]
async fn test_a_scan_can_go_on_behind_what_it_cannot_read() {
    let scene = ObjectScene::start(3, 3).await;
    let keys = MemoryNamespace::new(KeyOrder::Natural).connect("client");
    let ouroblob =
        Ouroblob::new(scene.client.clone(), scene.store.connect(), keys.clone(), Uuid::from_u128(1));
    for key in ["a", "c"] {
        ouroblob.put(key, "").await.expect("works");
    }
    let foreign = KeyPut { key: "b".to_owned(), value: "not ours".into(), ..KeyPut::default() };
    keys.put(foreign).await.expect("works");
    let mut scan = ouroblob.scan("", "");
    assert_eq!(scan.try_next().await.expect("works").expect("it is there").record.key, "a");
    let Err(Error::Unreadable { key: Some(key), .. }) = scan.try_next().await else {
        panic!("it is foreign")
    };
    let mut rest = ouroblob.scan(format!("{key}\0"), "");
    assert_eq!(rest.try_next().await.expect("works").expect("it is there").record.key, "c");
}

#[compio_sim::test]
async fn test_attributes_that_are_too_large_are_refused_before_the_data() {
    let scene = ObjectScene::start(3, 3).await;
    let ouroblob = open(&scene).await;
    let data = stream::once(async { panic!("nobody needs it") }).map(|()| Bytes::new());
    let put = ouroblob.put("a", data).attribute("text", "x".repeat(1 << 20)).await;
    assert!(matches!(put, Err(Error::Invalid(_))), "{put:?}");
    ouroblob.put("a", "").await.expect("works");
    let update = ouroblob.update("a").attribute("text", "x".repeat(1 << 20)).await;
    assert!(matches!(update, Err(Error::Invalid(_))), "{update:?}");
}
