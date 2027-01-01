//! What a process remembers of the keys of users. It needs Docker.

#![cfg(not(compio_sim))]

use std::time::Duration;
use std::time::Instant;

use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::MetaCache;
use ouroblob_meta::Nearest;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::address;
use ouroblob_types::Uuid;

fn options() -> OxiaOptions {
    OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(address()) }
}

fn put(key: &str, partition: Option<&str>, value: &'static str) -> KeyPut {
    let partition = partition.map(str::to_owned);
    KeyPut { key: key.to_owned(), value: value.into(), partition, ..KeyPut::default() }
}

async fn soon(mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(9), "only the age of the cache would do it");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[compio::test]
async fn test_what_is_remembered_is_never_older_than_what_was_seen_or_written() {
    let cache = MetaCache::new(1 << 20);
    let keys = OxiaKeys::connect_with(options(), None, cache.clone()).await.expect("connects");
    // On another thread it would be the same
    let same = OxiaKeys::connect_with(options(), None, cache).await.expect("connects");
    let other = OxiaKeys::connect(options(), None).await.expect("connects");
    for partition in [None, Some("p")] {
        let key = &format!("cache-{}", Uuid::new_v4());
        let read = async |keys: &OxiaKeys| {
            let found = keys.get_cached(key, partition).await.expect("works");
            found.map(|found| (found.value, found.version))
        };
        assert_eq!(read(&keys).await, None);
        let (_, version) = keys.put(put(key, partition, "1")).await.expect("works").expect("no condition");
        // It is the same whether it was remembered or not
        for keys in [&keys, &same, &other] {
            assert_eq!(read(keys).await, Some(("1".into(), version.clone())));
        }
        // Its own writes at once, also of another thread, and those of others soon
        for round in 0..20 {
            let value = if round % 2 == 0 { "2" } else { "3" };
            same.put(put(key, partition, value)).await.expect("works").expect("no condition");
            assert_eq!(read(&keys).await.expect("it is there").0, value);
        }
        other.put(put(key, partition, "4")).await.expect("works").expect("no condition");
        soon(async || read(&keys).await.expect("it is there").0 == "4").await;
        other.put(put(key, partition, "5")).await.expect("works").expect("no condition");
        // Whoever has seen it in another way doesn't get the older one after that
        let place = KeyPlace { partition: partition.map(str::to_owned), index: None };
        let found = keys.get(key, Nearest::AtOrBefore, &place).await.expect("works").expect("it is there");
        assert_eq!((&*found.key, &*found.value), (&**key, &b"5"[..]));
        assert_eq!(read(&keys).await.expect("it is there").0, "5");

        same.delete(key, Expected::Any, partition).await.expect("works");
        assert_eq!(read(&keys).await, None);
        keys.put(put(key, partition, "6")).await.expect("works").expect("no condition");
        assert_eq!(read(&same).await.expect("it is there").0, "6");
        same.delete_range(key, &format!("{key}~"), partition).await.expect("works");
        assert_eq!(read(&keys).await, None);
        keys.put(put(key, partition, "7")).await.expect("works").expect("no condition");
        assert!(read(&keys).await.is_some());
        other.delete_range(key, &format!("{key}~"), partition).await.expect("works");
        soon(async || read(&keys).await.is_none()).await;
    }
    for keys in [keys, same, other] {
        keys.close().await.expect("closes it");
    }
}

#[compio::test]
async fn test_a_key_that_was_read_is_remembered() {
    let keys = OxiaKeys::connect_with(options(), None, MetaCache::new(1 << 20)).await.expect("connects");
    let key = &format!("cache-{}", Uuid::new_v4());
    keys.put(put(key, Some("p"), "1")).await.expect("works").expect("no condition");
    // It takes a moment until it hears of the changes
    soon(async || {
        keys.get_cached(key, Some("p")).await.expect("works").expect("it is there");
        let mut read = std::pin::pin!(keys.get_cached(key, Some("p")));
        futures_util::future::poll_immediate(&mut read).await.is_some()
    })
    .await;
    keys.close().await.expect("closes it");
}
