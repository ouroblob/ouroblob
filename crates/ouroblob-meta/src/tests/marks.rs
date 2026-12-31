use super::*;
use crate::KeyOrder;
use crate::MemoryKeys;
use crate::MemoryMeta;
use crate::MemoryNamespace;
use crate::MemoryStore;

fn new() -> (MemoryMeta, MemoryKeys) {
    (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical).connect("a"))
}

/// Doesn't wait for anything.
fn at_once(may_delete_keys: bool) -> GiveUp {
    GiveUp { may_delete_keys, look_again_after: Duration::ZERO, pause: Duration::ZERO }
}

async fn mark_delete(keys: &MemoryKeys, number: usize) {
    let partition = Some(partitions()[number].as_str());
    keys.delete(&format!("{HIDDEN}mark-{number:04}"), Expected::Any, partition).await.expect("works");
}

#[test]
fn test_each_part_of_the_hashes_has_a_mark() {
    for (number, partition) in partitions().iter().enumerate() {
        let hash = xxh3_64(partition.as_bytes()) as u32 as usize;
        assert_eq!(hash / ((1 << 32) / MARKS), number, "{partition}");
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_has_the_same_id_for_good() {
    let (ours, theirs) = new();
    let id = namespace_open(&ours, &theirs, "a/b%2F").await.expect("opens it");
    assert_eq!(namespace_open(&ours, &theirs, "a/b%2F").await.expect("opens it"), id);
    assert_eq!(namespaces(&ours).await.expect("works"), [NamespaceEntry { id, name: "a/b%2F".to_owned() }]);
    let other = MemoryNamespace::new(KeyOrder::Natural).connect("a");
    assert_ne!(namespace_open(&ours, &other, "a").await.expect("opens it"), id);
    assert_eq!(namespaces(&ours).await.expect("works").len(), 2);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_loss_is_found_and_stays_until_somebody_accepts_it() {
    let (ours, theirs) = new();
    let id = namespace_open(&ours, &theirs, "a").await.expect("opens it");
    mark_delete(&theirs, 7).await;
    for _ in 0..2 {
        let result = namespace_open(&ours, &theirs, "a").await;
        assert!(matches!(result, Err(Error::NamespaceLost { lost: 1, .. })), "{result:?}");
    }
    assert_eq!(marks_lost(&theirs, id).await.expect("works"), 1);
    // As if somebody had made it anew
    let empty = MemoryNamespace::new(KeyOrder::Natural).connect("a");
    let result = namespace_open(&ours, &empty, "a").await;
    assert!(matches!(result, Err(Error::NamespaceLost { lost: MARKS, .. })), "{result:?}");

    assert_eq!(marks_renew(&theirs, id).await.expect("works"), 1);
    assert_eq!(namespace_open(&ours, &theirs, "a").await.expect("opens it"), id);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_that_is_half_made_is_finished_and_not_listed_before() {
    let (ours, theirs) = new();
    let id = Uuid::from_u128(5);
    namespace_write(&ours, &namespace_key("a"), StoredNamespace::new(id, false), None).await.expect("works");
    marks_write(&theirs, id, &BTreeMap::new(), Expected::Absent).await.expect("works");
    mark_delete(&theirs, 3).await;
    assert_eq!(namespaces(&ours).await.expect("works"), []);
    assert_eq!(namespace_open(&ours, &theirs, "a").await.expect("opens it"), id);
    assert_eq!(namespaces(&ours).await.expect("works").len(), 1);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_of_a_cluster_or_of_another_one_is_refused() {
    let (ours, theirs) = new();
    let is_taken = |result| matches!(result, Err(Error::NamespaceTaken { .. }));
    namespace_open(&MemoryStore::new().connect(), &theirs, "a").await.expect("opens it");
    assert!(is_taken(namespace_open(&ours, &theirs, "a").await), "another cluster has it");
    let own = MemoryNamespace::new(KeyOrder::Natural).connect("a");
    own.put(KeyPut { key: CLUSTER_FORMAT.key(), ..KeyPut::default() }).await.expect("works");
    assert!(is_taken(namespace_open(&ours, &own, "b").await), "it has the state of a cluster");
    assert_eq!(namespaces(&ours).await.expect("works"), []);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_nothing_is_opened_before_the_upgrade_is_finished() {
    let (ours, theirs) = new();
    ours.config_set(CLUSTER_FORMAT, 2).await.expect("works");
    let result = namespace_open(&ours, &theirs, "a").await;
    assert!(matches!(result, Err(Error::NotUpgraded { found: 2, needed: 3 })), "{result:?}");
    assert!(ours.record_scan(NAMESPACES, NAMESPACES_END, 1).await.expect("works").is_empty());
}

#[test]
fn test_the_guards_are_spread_as_evenly() {
    let parts = guard_keys().iter().map(|key| xxh3_64(key.as_bytes()) as u32 as usize / ((1 << 32) / MARKS));
    assert_eq!(parts.collect::<Vec<_>>(), (0..MARKS).collect::<Vec<_>>());
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_that_the_cluster_has_forgotten_gets_its_old_id() {
    let (ours, theirs) = new();
    let is_taken = |result| matches!(result, Err(Error::NamespaceTaken { .. }));
    assert!(is_taken(namespace_adopt(&ours, &theirs, "a").await), "nobody has used it");
    let id = namespace_open(&ours, &theirs, "a").await.expect("opens it");
    assert!(is_taken(namespace_adopt(&ours, &theirs, "a").await), "it is known");
    assert!(is_taken(namespace_adopt(&ours, &theirs, "b").await), "its id is known");

    // It has lost its record. Whoever opens it then leaves another one, with a new id
    let ours = MemoryStore::new().connect();
    assert!(is_taken(namespace_open(&ours, &theirs, "a").await));
    assert_eq!(namespaces(&ours).await.expect("works"), []);
    assert_eq!(namespace_adopt(&ours, &theirs, "a").await.expect("adopts it"), id);
    assert_eq!(namespace_open(&ours, &theirs, "a").await.expect("opens it"), id);

    // Nobody can tell whose it is without all marks
    let ours = MemoryStore::new().connect();
    mark_delete(&theirs, 9).await;
    assert!(is_taken(namespace_adopt(&ours, &theirs, "a").await));
    marks_write(&theirs, Uuid::from_u128(1), &marks_find(&theirs).await.expect("works"), Expected::Absent)
        .await
        .expect("works");
    assert!(is_taken(namespace_adopt(&ours, &theirs, "a").await), "one has another id");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_is_given_up_only_if_nobody_needs_it() {
    let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (user, person) = (namespace.connect("a"), namespace.connect("b"));
    let give_up =
        async |may_delete_keys| namespace_give_up(&ours, Some(&person), "a", at_once(may_delete_keys)).await;
    let refused = |result: Result<GivenUp, Error>| match result {
        Err(Error::NamespaceTaken { reason, .. }) => reason.to_owned(),
        result => panic!("{result:?}"),
    };
    assert!(refused(give_up(true).await).contains("doesn't know it"));
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    user.put(KeyPut { key: "b/c".to_owned(), ..KeyPut::default() }).await.expect("works");
    for may_delete_keys in [false, true] {
        assert!(refused(give_up(may_delete_keys).await).contains("a program uses it"));
    }
    assert_eq!(namespace_open(&ours, &user, "a").await.expect("as before"), id);
    user.close().await.expect("closes it");
    assert!(refused(give_up(false).await).contains("still has keys"));
    assert!(!namespace_given_up(&ours, id).await.expect("works"));

    assert_eq!(give_up(true).await.expect("nobody needs it"), GivenUp::Gone(id));
    assert!(namespace_given_up(&ours, id).await.expect("works"));
    assert_eq!(namespaces(&ours).await.expect("works"), []);
    assert!(refused(give_up(true).await).contains("doesn't know it"));

    // The name is free for another one, without the old keys
    let user = namespace.connect("c");
    assert_ne!(namespace_open(&ours, &user, "a").await.expect("opens it"), id);
    let place = KeyPlace::default();
    assert_eq!(user.get("b/c", crate::Nearest::Equal, &place).await.expect("works"), None);
    // One that Oxia doesn't have any more
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    let result = namespace_give_up(&ours, None::<&MemoryKeys>, "a", at_once(false)).await;
    assert!(refused(result).contains("nobody can tell"));
    let given_up = namespace_give_up(&ours, None::<&MemoryKeys>, "a", at_once(true)).await;
    assert_eq!(given_up.expect("nobody can use it"), GivenUp::Gone(id));
    let result = namespace_adopt(&ours, &user, "a").await;
    assert!(refused(result.map(GivenUp::Gone)).contains("it was given up"));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_giving_up_goes_on_wherever_it_stopped() {
    let (store, namespace) = (MemoryStore::new(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (ours, theirs) = (store.connect(), namespace.connect("a"));
    let user = namespace.connect("b");
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    user.close().await.expect("closes it");
    // After the first write, which says that somebody is giving it up
    for writes in 1..4 {
        store.fail_write(writes, crate::WriteFault::Away);
        assert!(namespace_give_up(&ours, Some(&theirs), "a", at_once(true)).await.is_err(), "{writes}");
        store.set_away(false);
        let opened = namespace_open(&ours, &theirs, "a").await;
        assert!(opened.is_err(), "{writes}: {opened:?}");
    }
    assert_eq!(
        namespace_give_up(&ours, Some(&theirs), "a", at_once(true)).await.expect("goes on"),
        GivenUp::Gone(id)
    );
    assert_ne!(namespace_open(&ours, &theirs, "a").await.expect("opens it"), id);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_that_has_lost_keys_to_it_never_opens_again() {
    // Before the keys go, and after them, but before all marks
    for writes in [0, 1] {
        let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
        let (user, person) = (namespace.connect("a"), namespace.connect("b"));
        let id = namespace_open(&ours, &user, "a").await.expect("opens it");
        user.put(KeyPut { key: "b".to_owned(), ..KeyPut::default() }).await.expect("works");
        user.close().await.expect("closes it");
        namespace.fail_write(writes, crate::KeyFault::Dropped(Duration::ZERO));
        assert!(namespace_give_up(&ours, Some(&person), "a", at_once(true)).await.is_err(), "{writes}");
        assert!(!namespace.clear_fault(), "{writes}");
        assert!(!namespace_given_up(&ours, id).await.expect("works"));
        let opened = namespace_open(&ours, &person, "a").await;
        assert!(matches!(opened, Err(Error::NamespaceTaken { .. })), "{writes}: {opened:?}");
        // Somebody has allowed it already
        let given_up = namespace_give_up(&ours, Some(&person), "a", at_once(false)).await;
        assert_eq!(given_up.expect("goes on"), GivenUp::Gone(id));
        assert!(marks_find(&person).await.expect("works").is_empty());
    }
}

/// If it isn't gone, then it is whole, though it may have to be taken back.
#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_two_who_give_up_a_namespace_agree() {
    for _ in 0..20 {
        let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
        let (user, person) = (namespace.connect("a"), namespace.connect("b"));
        let id = namespace_open(&ours, &user, "a").await.expect("opens it");
        user.put(KeyPut { key: "b".to_owned(), ..KeyPut::default() }).await.expect("works");
        user.close().await.expect("closes it");
        let give_up = async |may_delete_keys| {
            namespace_give_up(&ours, Some(&person), "a", at_once(may_delete_keys)).await
        };
        let results = futures_util::future::join(give_up(true), give_up(false)).await;
        if namespace_given_up(&ours, id).await.expect("works") {
            assert_eq!(namespaces(&ours).await.expect("works"), [], "{results:?}");
        } else {
            _ = namespace_take_back(&ours, "a").await;
            assert_eq!(namespace_open(&ours, &person, "a").await.expect("opens it"), id);
            let key = person.get("b", crate::Nearest::Equal, &KeyPlace::default()).await.expect("works");
            assert!(key.is_some(), "{results:?}");
        }
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_new_id_that_nothing_uses_is_not_given_up_instead_of_the_old_one() {
    let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (user, person) = (namespace.connect("a"), namespace.connect("b"));
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    user.close().await.expect("closes it");
    let stored = ours.record_get("namespace:a").await.expect("works").expect("it is there");
    assert!(ours.record_delete("namespace:a", stored.version).await.expect("works"));
    // This leaves a new id
    assert!(namespace_open(&ours, &person, "a").await.is_err());
    match namespace_give_up(&ours, Some(&person), "a", at_once(true)).await {
        Err(Error::NamespaceTaken { reason, .. }) => assert!(reason.contains("accept-loss"), "{reason}"),
        result => panic!("{result:?}"),
    }
    assert_eq!(namespace_adopt(&ours, &person, "a").await.expect("adopts it"), id);
    assert_eq!(
        namespace_give_up(&ours, Some(&person), "a", at_once(true)).await.expect("nobody uses it"),
        GivenUp::Gone(id)
    );
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_all_of_a_namespace_stays_for_a_day_after_it_was_given_up() {
    let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (user, person) = (namespace.connect("a"), namespace.connect("b"));
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    user.put(KeyPut { key: "b".to_owned(), ..KeyPut::default() }).await.expect("works");
    user.close().await.expect("closes it");
    assert_eq!(namespaces_closed(&ours).await.expect("works"), []);
    let result = namespace_take_back(&ours, "a").await;
    assert!(matches!(result, Err(Error::NamespaceTaken { .. })), "{result:?}");

    let how = GiveUp { look_again_after: Duration::ZERO, ..GiveUp::new(true) };
    for _ in 0..2 {
        let result = namespace_give_up(&ours, Some(&person), "a", how).await.expect("nobody uses it");
        assert!(matches!(result, GivenUp::Closed(left) if left > how.pause / 2), "{result:?}");
        assert!(namespace_open(&ours, &person, "a").await.is_err());
        let closed = &namespaces_closed(&ours).await.expect("works")[0];
        assert!(closed.closed_ms.is_some() && !closed.is_deleting, "{closed:?}");
    }
    // It has keys, but that doesn't open it again after it was closed
    let result = namespace_give_up(&ours, Some(&person), "a", at_once(false)).await;
    assert!(matches!(result, Err(Error::NamespaceTaken { .. })), "{result:?}");
    assert!(namespace_open(&ours, &person, "a").await.is_err());
    // Its data is still needed
    assert_eq!(namespaces(&ours).await.expect("works"), [NamespaceEntry { id, name: "a".to_owned() }]);
    assert!(!namespace_given_up(&ours, id).await.expect("works"));

    namespace_take_back(&ours, "a").await.expect("nothing is deleted");
    assert_eq!(namespace_open(&ours, &person, "a").await.expect("opens it"), id);
    let found = person.get("b", crate::Nearest::Equal, &KeyPlace::default()).await.expect("works");
    assert!(found.is_some());
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_namespace_that_has_lost_a_mark_does_not_count_as_empty() {
    let (ours, namespace) = (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (user, person) = (namespace.connect("a"), namespace.connect("b"));
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    user.close().await.expect("closes it");
    mark_delete(&person, 7).await;
    match namespace_give_up(&ours, Some(&person), "a", at_once(false)).await {
        Err(Error::NamespaceTaken { reason, .. }) => assert!(reason.contains("has lost some"), "{reason}"),
        result => panic!("{result:?}"),
    }
    let given_up = namespace_give_up(&ours, Some(&person), "a", at_once(true)).await;
    assert_eq!(given_up.expect("somebody has said so"), GivenUp::Gone(id));
}

/// A client whose session has ended shows itself again, and stops once the namespace is given up.
#[cfg(compio_sim)]
#[compio_sim::test]
async fn test_a_client_is_seen_until_its_namespace_is_given_up() {
    let (store, namespace) = (MemoryStore::new(), MemoryNamespace::new(KeyOrder::Hierarchical));
    let (ours, user, person) = (store.connect(), namespace.connect("a"), namespace.connect("b"));
    let id = namespace_open(&ours, &user, "a").await.expect("opens it");
    let (meta, keys) = (store.connect(), user.clone());
    let task = compio::runtime::spawn(async move { namespace_stay(&meta, &keys, "a", id).await });
    let how = GiveUp { pause: Duration::ZERO, ..GiveUp::new(true) };
    for _ in 0..5 {
        sleep(LOOK * 2).await;
        // As if its session had ended
        let clients = person.list(CLIENTS, CLIENTS_END, &KeyPlace::default()).await.expect("works");
        let clients = clients.try_collect::<Vec<_>>().await.expect("works");
        assert!(!clients.is_empty());
        for client in clients {
            person.delete(&client, Expected::Any, None).await.expect("works");
        }
        let result = namespace_give_up(&ours, Some(&person), "a", how).await;
        assert!(matches!(result, Err(Error::NamespaceTaken { .. })), "{result:?}");
        user.put(KeyPut { key: "b".to_owned(), ..KeyPut::default() }).await.expect("it goes on");
    }
    // One that nobody can see now, and that comes back later
    let clients = person.list(CLIENTS, CLIENTS_END, &KeyPlace::default()).await.expect("works");
    for client in clients.try_collect::<Vec<_>>().await.expect("works") {
        person.delete(&client, Expected::Any, None).await.expect("works");
    }
    namespace_give_up(&ours, Some(&person), "a", GiveUp { look_again_after: Duration::ZERO, ..how })
        .await
        .expect("nobody sees it");
    assert!(task.await.expect("it ends by itself"));
    let put = user.put(KeyPut { key: "b".to_owned(), ..KeyPut::default() }).await;
    assert!(matches!(put, Err(Error::Closed)), "{put:?}");
}
