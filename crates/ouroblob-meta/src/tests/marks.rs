use super::*;
use crate::KeyOrder;
use crate::MemoryKeys;
use crate::MemoryMeta;
use crate::MemoryNamespace;
use crate::MemoryStore;

fn new() -> (MemoryMeta, MemoryKeys) {
    (MemoryStore::new().connect(), MemoryNamespace::new(KeyOrder::Hierarchical).connect("a"))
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
    namespace_write(&ours, &namespace_key("a"), id, false, None).await.expect("works");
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
