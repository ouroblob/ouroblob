use std::cell::Cell;

use super::*;
use crate::AUTO_REGISTER_SHELVES;
use crate::meta::tests::Cluster;
use crate::meta::tests::meta_tests;

#[derive(Default)]
struct MemoryCluster {
    store: MemoryStore,
    last: Cell<u64>,
}

impl Cluster for MemoryCluster {
    type Meta = MemoryMeta;

    async fn join(&self) -> MemoryMeta {
        self.store.connect()
    }

    async fn shelf(&self, id: ShelfId) -> Option<ShelfRecord> {
        let state = self.store.lock();
        state.records.iter().find_map(|(key, record)| {
            let uuid = key.strip_prefix("shelf:")?.parse().ok()?;
            let shelf = encoding::decode_shelf(key, uuid, &record.value).expect("a shelf");
            (shelf.id == id).then_some(shelf)
        })
    }

    async fn node(&self, id: NodeId) -> Option<NodeRecord> {
        self.store.node(id)
    }

    async fn stats(&self, node: NodeId, shelf: ShelfId) -> (Option<NodeStats>, Option<ShelfStats>) {
        (self.store.node_stats(node), self.store.shelf_stats(shelf))
    }

    fn unique(&self) -> u64 {
        self.last.set(self.last.get() + 1);
        self.last.get()
    }
}

meta_tests! {
    MemoryCluster::default(),
    #[cfg_attr(compio_sim, compio_sim::test)]
    #[cfg_attr(not(compio_sim), compio::test)]
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_process_that_lost_its_session_must_claim_again() {
    let owner = MemoryStore::new().connect();
    let node = NodeId::new(1);
    owner.node_claim(node, NodeRecord::default()).await.expect("claims it");
    owner.end_session();
    let result = owner.node_report(node, NodeStats::default()).await;
    assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    let claim = owner.node_claim(node, NodeRecord::default()).await.expect("claims it again");
    assert_eq!(claim, Claim::New);
    owner.node_report(node, NodeStats::default()).await.expect("has it again");
}

#[test]
fn test_connecting_writes_the_defaults_of_the_config() {
    let store = MemoryStore::new();
    store.connect();
    let key = AUTO_REGISTER_SHELVES.key();
    assert_eq!(store.lock().value(&key), Some("true".as_bytes()));
    store.lock().put(key.clone(), "false".into(), None);
    store.connect();
    assert_eq!(store.lock().value(&key), Some("false".as_bytes()));
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_write_goes_wrong_as_it_was_told() {
    let store = MemoryStore::new();
    let records = store.connect();
    let put = async |key, expected| records.record_put(key, Vec::new(), expected).await;
    store.fail_write(1, WriteFault::Repeated);
    let version = put("a", None).await.expect("works").expect("the first goes well");
    assert_eq!(put("b", None).await.expect("works"), None);
    assert!(records.record_get("b").await.expect("works").is_some(), "it is done all the same");
    assert!(!store.clear_fault());

    store.fail_write(0, WriteFault::Repeated);
    assert!(!records.record_delete("a", version).await.expect("works"));
    assert_eq!(records.record_get("a").await.expect("works"), None, "it is done all the same");
    store.fail_write(0, WriteFault::Away);
    assert!(put("a", None).await.is_err());
    assert!(records.record_get("a").await.is_err());
    store.set_away(false);
    assert_eq!(records.record_get("a").await.expect("works"), None, "it wasn't done");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_an_older_state_comes_back() {
    let store = MemoryStore::new();
    let records = store.connect();
    let put = async |key, value: &str| records.record_put(key, value.into(), None).await.expect("works");
    put("a", "old").await;
    records.node_claim(NodeId::new(1), NodeRecord::default()).await.expect("claims it");
    let snapshot = store.snapshot();
    let last = put("b", "new").await;
    store.restore(&snapshot);
    assert!(records.record_get("a").await.expect("works").is_some());
    assert_eq!(records.record_get("b").await.expect("works"), None);
    assert!(store.node(NodeId::new(1)).is_none(), "its session has ended");
    assert_eq!(put("c", "other").await, last, "versions are given out again");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_the_store_is_away_for_one_process_only() {
    let store = MemoryStore::new();
    let (first, second) = (store.connect(), store.connect());
    first.set_away(true);
    assert!(first.record_get("a").await.is_err());
    assert_eq!(second.record_get("a").await.expect("works"), None);
    first.set_away(false);
    assert_eq!(first.record_get("a").await.expect("works again"), None);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_process_with_a_cache_hears_of_changes_when_it_is_told() {
    let store = MemoryStore::new();
    let (writer, reader) = (store.connect(), store.connect_with(MetaCache::new(10_000)));
    let cached = async || reader.record_get_cached("a").await.expect("works");
    let mut version = writer.record_put("a", b"1".to_vec(), None).await.expect("works");
    assert_eq!(cached().await, Some("1".into()));
    version = writer.record_put("a", b"2".to_vec(), version).await.expect("works");
    assert_eq!(cached().await, Some("1".into()), "it hasn't heard of the other one");
    assert_eq!(reader.hear(10), 2);
    assert_eq!(cached().await, Some("2".into()));

    version = reader.record_put("a", b"3".to_vec(), version).await.expect("works");
    assert_eq!(cached().await, Some("3".into()), "it has written it itself");
    writer.record_delete("a", version.expect("was written")).await.expect("works");
    assert_eq!(cached().await, Some("3".into()));
    assert_eq!(reader.record_get("a").await.expect("works"), None, "this one always asks");
    assert_eq!(cached().await, None);
    assert_eq!(reader.hear(1) + reader.hear(9), 2);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_shelf_that_can_not_be_read_hides_no_other() {
    let meta = MemoryStore::new().connect();
    for id in 1..=3 {
        let new = crate::NewShelf {
            uuid: Uuid::from_u128(id),
            disk: ouroblob_types::Disk::Ssd,
            zone: "a".into(),
            capacity_bytes: 1,
            filesystem: String::new(),
            device: String::new(),
            serial: String::new(),
        };
        meta.shelf_register(new).await.expect("works");
    }
    let key = key::shelf(Uuid::from_u128(2));
    let version = meta.record_get(&key).await.expect("works").expect("it is there").version;
    meta.record_put(&key, vec![255; 9], Some(version)).await.expect("works");
    let ShelfRecords { found, damaged } = meta.shelf_records().await.expect("works");
    assert_eq!(found.iter().map(|(shelf, _)| shelf.id.get()).collect::<Vec<_>>(), [1, 3]);
    assert!(damaged.len() == 1 && damaged[0].to_string().contains(&key), "{damaged:?}");
}
