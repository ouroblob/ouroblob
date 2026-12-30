//! They need Docker, for an Oxia server.

use std::num::NonZeroUsize;

use ouroblob_types::Uuid;

use super::*;
use crate::meta::tests::soon;

const LONG: Duration = Duration::from_secs(3600);

fn cache() -> Cache {
    Cache::new(NonZeroUsize::new(10).expect("not zero"), LONG)
}

/// Lets the cache read a record, and returns whether it remembers it.
fn remembers(cache: &mut Cache, key: &str) -> bool {
    let read = cache.begin_read(key);
    cache.end_read(key, read, None);
    cache.get(key).is_some()
}

#[test]
fn test_a_changed_record_is_forgotten_and_no_other() {
    let (key, version_id) = ("a".to_owned(), Some(1));
    for change in [
        Notification::KeyCreated { key: key.clone(), version_id },
        Notification::KeyModified { key: key.clone(), version_id },
        Notification::KeyDeleted { key },
    ] {
        let mut cache = cache();
        cache.turn_on();
        assert!(remembers(&mut cache, "a") && remembers(&mut cache, "b"));
        apply(&mut cache, &change);
        assert_eq!(["a", "b"].map(|key| cache.get(key).is_some()), [false, true], "{change}");
    }
}

#[test]
fn test_everything_is_forgotten_when_any_record_may_have_changed() {
    let range = Notification::KeyRangeDeleted { key: "x".to_owned(), key_range_last: Some("y".to_owned()) };
    for change in [Notification::NotificationsMissed, range] {
        let mut cache = cache();
        cache.turn_on();
        assert!(remembers(&mut cache, "a"));
        apply(&mut cache, &change);
        assert_eq!(cache.get("a"), None, "{change}");
        assert!(remembers(&mut cache, "a"), "later changes are heard of");
    }
}

#[compio::test]
async fn test_the_cache_is_on_only_while_it_listens() {
    let address = ouroblob_test_oxia::address();
    let connect = async || OxiaClient::builder().service_address(address).build().await.expect("connects");
    let (client, other) = (connect().await, connect().await);
    let cache = Rc::new(RefCell::new(cache()));
    let listener = compio::runtime::spawn(listen(client.clone(), Rc::clone(&cache)));
    let key = Uuid::new_v4().to_string();
    assert!(!remembers(&mut cache.borrow_mut(), &key), "it doesn't listen yet");

    soon(async || remembers(&mut cache.borrow_mut(), &key)).await;
    other.put(&key, "").await.expect("writes it");
    soon(async || cache.borrow_mut().get(&key).is_none()).await;
    assert!(remembers(&mut cache.borrow_mut(), &key));
    client.close().await.expect("closes");
    listener.await.expect("ends without a panic");
    assert!(!remembers(&mut cache.borrow_mut(), &key));
}
