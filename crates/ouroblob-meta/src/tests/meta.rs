//! What every implementation must do. `meta_tests!` runs all of it on one.

use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

use ouroblob_types::Disk;

use super::*;
use crate::AUTO_REGISTER_SHELVES;
use crate::DiskStats;
use crate::Records;
use crate::ShelfStats;
use crate::ShelfStatus;

/// A store of the cluster state that processes can join.
pub(crate) trait Cluster {
    type Meta: Meta + crate::Cluster + Records + Clone + 'static;

    /// Starts a process.
    async fn join(&self) -> Self::Meta;

    /// Reads a shelf by its id.
    async fn shelf(&self, id: ShelfId) -> Option<ShelfRecord>;

    /// Reads the record of a live node.
    async fn node(&self, id: NodeId) -> Option<NodeRecord>;

    /// Reads the stats of a live node and of a claimed shelf.
    async fn stats(&self, node: NodeId, shelf: ShelfId) -> (Option<NodeStats>, Option<ShelfStats>);

    /// Returns a number that no other test on the store uses.
    fn unique(&self) -> u64;
}

fn new_shelf(cluster: &impl Cluster) -> NewShelf {
    NewShelf {
        uuid: Uuid::from_u128(cluster.unique().into()),
        disk: Disk::Ssd,
        zone: "a".into(),
        capacity_bytes: 100,
        filesystem: "ext4".into(),
        device: "vda2".into(),
        serial: String::new(),
    }
}

fn new_node(cluster: &impl Cluster) -> NodeId {
    NodeId::new(cluster.unique())
}

fn record(version: &str) -> NodeRecord {
    NodeRecord { version: version.into(), ..NodeRecord::default() }
}

fn assert_shelf_claimed(result: Result<Claim, Error>, by: NodeId) {
    match result {
        Err(Error::ShelfClaimed { node, .. }) => assert_eq!(node, by),
        result => panic!("the shelf is not claimed: {result:?}"),
    }
}

/// Waits until something is so that another process has changed.
pub(crate) async fn soon(mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(5), "it takes too long");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

macro_rules! meta_tests {
    ($cluster:expr, $(#[$attr:meta])+) => {
        crate::meta::tests::meta_tests! { @each meta, $cluster, { $(#[$attr])+ },
            test_a_shelf_keeps_its_id_and_what_was_registered
            test_clients_that_register_at_once_never_share_an_id
            test_a_shelf_registered_by_two_at_once_gets_one_id
            test_the_state_changes_and_the_index_still_finds_the_shelf
            test_an_unknown_shelf_has_no_state
            test_a_state_changes_only_from_the_expected_one
            test_a_state_changes_only_over_the_expected_write
            test_all_shelves_are_listed_with_their_states
            test_one_of_two_that_race_to_change_a_state_wins
            test_a_claimed_shelf_is_refused_to_others
            test_a_claimed_node_is_refused_to_others
            test_one_of_two_that_race_for_a_claim_wins
            test_claims_go_away_when_their_owner_gives_them_up
            test_closing_leaves_the_claims_of_others_alone
            test_a_single_shelf_is_given_up
            test_only_the_owner_of_a_shelf_can_give_it_up
            test_stats_are_reported_by_the_owner_only
            test_a_shelf_is_found_once_it_is_registered
            test_a_config_is_the_same_for_all
            test_only_one_process_is_the_compactor
        }
        crate::meta::tests::meta_tests! { @each cluster, $cluster, { $(#[$attr])+ },
            test_a_node_is_listed_while_it_lives
            test_the_owner_of_a_shelf_is_known_while_it_has_it
            test_a_shelf_is_listed_while_a_node_has_it
            test_how_shelves_are_is_listed_while_a_node_has_them
            test_what_the_compactor_found_out_stays
        }
        crate::meta::tests::meta_tests! { @each records, $cluster, { $(#[$attr])+ },
            test_a_record_changes_only_from_the_expected_version
            test_records_are_listed_in_the_order_of_the_bytes
            test_own_writes_are_remembered_and_others_heard_of
            test_only_one_of_two_changes_of_the_same_version_is_done
        }
    };
    (@each $module:ident, $cluster:expr, $attrs:tt, $($name:ident)+) => {
        $(crate::meta::tests::meta_tests! { @one $module, $cluster, $attrs, $name })+
    };
    (@one $module:ident, $cluster:expr, { $(#[$attr:meta])+ }, $name:ident) => {
        $(#[$attr])+
        async fn $name() {
            crate::$module::tests::$name(&$cluster).await;
        }
    };
}
pub(crate) use meta_tests;

pub(crate) async fn test_a_shelf_keeps_its_id_and_what_was_registered(cluster: &impl Cluster) {
    let shelf = new_shelf(cluster);
    let first = cluster.join().await;
    let registered = first.shelf_register(shelf.clone()).await.expect("registers it");
    assert_ne!(registered.id.get(), 0);
    assert_ne!(registered.created_ms, 0);
    assert_eq!((registered.state, &registered.shelf), (ShelfState::Registered, &shelf));
    first.close().await.expect("closes");

    let second = cluster.join().await;
    let moved = NewShelf { zone: "b".into(), device: "sdb".into(), ..shelf };
    assert_eq!(second.shelf_register(moved).await.expect("finds it"), registered);
    assert_eq!(cluster.shelf(registered.id).await, Some(registered));
}

pub(crate) async fn test_clients_that_register_at_once_never_share_an_id(cluster: &impl Cluster) {
    const TASKS: usize = 8;
    const SHELVES: usize = 10;
    let clients = [cluster.join().await, cluster.join().await];
    let tasks: Vec<_> = (0..TASKS)
        .map(|task| {
            let meta = clients[task % clients.len()].clone();
            let shelves: Vec<_> = (0..SHELVES).map(|_| new_shelf(cluster)).collect();
            compio::runtime::spawn(async move {
                let mut ids = Vec::new();
                for shelf in shelves {
                    ids.push(meta.shelf_register(shelf).await.expect("registers it").id);
                }
                ids
            })
        })
        .collect();
    let mut ids = BTreeSet::new();
    for task in tasks {
        ids.extend(task.await.expect("no panic"));
    }
    assert_eq!(ids.len(), TASKS * SHELVES);
}

pub(crate) async fn test_a_shelf_registered_by_two_at_once_gets_one_id(cluster: &impl Cluster) {
    let clients = [cluster.join().await, cluster.join().await];
    for _ in 0..10 {
        let shelf = new_shelf(cluster);
        let tasks = clients.clone().map(|meta| {
            let shelf = shelf.clone();
            compio::runtime::spawn(async move { meta.shelf_register(shelf).await.expect("registers it") })
        });
        let [a, b] = tasks;
        assert_eq!(a.await.expect("no panic"), b.await.expect("no panic"));
    }
}

pub(crate) async fn test_the_state_changes_and_the_index_still_finds_the_shelf(cluster: &impl Cluster) {
    let meta = cluster.join().await;
    let mut shelf = meta.shelf_register(new_shelf(cluster)).await.expect("registers it");
    for state in [
        ShelfState::Active,
        ShelfState::Active,
        ShelfState::Draining,
        ShelfState::Drained,
        ShelfState::Removed,
    ] {
        meta.shelf_set_state(shelf.shelf.uuid, shelf.state, state).await.expect("changes it");
        shelf.state = state;
        assert_eq!(cluster.shelf(shelf.id).await.as_ref(), Some(&shelf));
    }
    assert_eq!(meta.shelf_register(shelf.shelf.clone()).await.expect("finds it"), shelf);
}

pub(crate) async fn test_all_shelves_are_listed_with_their_states(cluster: &impl Cluster) {
    let meta = cluster.join().await;
    let mut shelves = Vec::new();
    for state in [ShelfState::Registered, ShelfState::Active, ShelfState::Drained] {
        let shelf = meta.shelf_register(new_shelf(cluster)).await.expect("registers it");
        meta.shelf_set_state(shelf.shelf.uuid, ShelfState::Registered, state).await.expect("changes it");
        shelves.push(ShelfRecord { state, ..shelf });
    }
    // Neither claims nor stats are among them
    meta.shelf_claim(shelves[0].id, new_node(cluster)).await.expect("claims it");
    let listed = meta.shelf_records().await.expect("lists them").found;
    let mut listed: Vec<_> = listed.into_iter().map(|(shelf, _)| shelf).collect();
    assert!(listed.is_sorted_by_key(|shelf| shelf.id));
    listed.retain(|shelf| shelves.iter().any(|known| known.id == shelf.id));
    assert_eq!(listed, shelves);
}

pub(crate) async fn test_a_state_changes_only_over_the_expected_write(cluster: &impl Cluster) {
    let meta = cluster.join().await;
    let shelf = meta.shelf_register(new_shelf(cluster)).await.expect("registers it");
    let uuid = shelf.shelf.uuid;
    let version = async || {
        let listed = meta.shelf_records().await.expect("lists them").found;
        listed.into_iter().find(|(found, _)| found.id == shelf.id).expect("it is there").1
    };
    let first = version().await;
    assert!(meta.shelf_replace_state(uuid, first, ShelfState::Draining).await.expect("works"));
    let draining = version().await;
    // The same state again is another write
    for (from, to) in [(ShelfState::Draining, ShelfState::Active), (ShelfState::Active, ShelfState::Draining)]
    {
        meta.shelf_set_state(uuid, from, to).await.expect("changes it");
    }
    assert!(!meta.shelf_replace_state(uuid, draining, ShelfState::Drained).await.expect("works"));
    let expected = ShelfRecord { state: ShelfState::Draining, ..shelf.clone() };
    assert_eq!(cluster.shelf(shelf.id).await, Some(expected));
    assert!(meta.shelf_replace_state(uuid, version().await, ShelfState::Drained).await.expect("works"));
    let expected = ShelfRecord { state: ShelfState::Drained, ..shelf.clone() };
    assert_eq!(cluster.shelf(shelf.id).await, Some(expected));
}

pub(crate) async fn test_an_unknown_shelf_has_no_state(cluster: &impl Cluster) {
    let uuid = new_shelf(cluster).uuid;
    let meta = cluster.join().await;
    let result = meta.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await;
    assert!(matches!(result, Err(Error::UnknownShelf { uuid: unknown }) if unknown == uuid), "{result:?}");
}

fn assert_state(result: Result<(), Error>, expected: ShelfState) {
    assert!(matches!(result, Err(Error::UnexpectedState { found, .. }) if found == expected), "{result:?}");
}

pub(crate) async fn test_a_state_changes_only_from_the_expected_one(cluster: &impl Cluster) {
    let (node, other) = (cluster.join().await, cluster.join().await);
    for state in [ShelfState::Draining, ShelfState::Drained, ShelfState::Removed] {
        let shelf = node.shelf_register(new_shelf(cluster)).await.expect("registers it");
        let uuid = shelf.shelf.uuid;
        other.shelf_set_state(uuid, ShelfState::Registered, state).await.expect("changes it");
        assert_state(node.shelf_set_state(uuid, shelf.state, ShelfState::Active).await, state);
        // As after a reply that was lost
        other.shelf_set_state(uuid, ShelfState::Registered, state).await.expect("is there already");
        assert_eq!(cluster.shelf(shelf.id).await, Some(ShelfRecord { state, ..shelf }));
    }
}

pub(crate) async fn test_one_of_two_that_race_to_change_a_state_wins(cluster: &impl Cluster) {
    let clients = [(cluster.join().await, ShelfState::Active), (cluster.join().await, ShelfState::Removed)];
    for _ in 0..10 {
        let shelf = clients[0].0.shelf_register(new_shelf(cluster)).await.expect("registers it");
        let uuid = shelf.shelf.uuid;
        let tasks = clients.clone().map(|(meta, state)| {
            compio::runtime::spawn(async move { meta.shelf_set_state(uuid, shelf.state, state).await })
        });
        let [active, removed] = tasks;
        let (active, removed) = (active.await.expect("no panic"), removed.await.expect("no panic"));
        let state = cluster.shelf(shelf.id).await.expect("is registered").state;
        let refused = if active.is_ok() { removed } else { active };
        assert_state(refused, state);
    }
}

pub(crate) async fn test_a_claimed_shelf_is_refused_to_others(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let (node, other_node) = (new_node(cluster), new_node(cluster));
    let shelf = owner.shelf_register(new_shelf(cluster)).await.expect("registers it").id;
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("claims it"), Claim::New);
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("has it already"), Claim::Kept);
    assert_shelf_claimed(other.shelf_claim(shelf, other_node).await, node);
    // The same id in another process is not the same node.
    assert_shelf_claimed(other.shelf_claim(shelf, node).await, node);
}

pub(crate) async fn test_a_claimed_node_is_refused_to_others(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let node = new_node(cluster);
    assert_eq!(owner.node_claim(node, record("1")).await.expect("claims it"), Claim::New);
    let result = other.node_claim(node, record("2")).await;
    assert!(matches!(result, Err(Error::NodeClaimed { node: claimed }) if claimed == node), "{result:?}");
    assert_eq!(cluster.node(node).await, Some(record("1")));
    assert_eq!(owner.node_claim(node, record("3")).await.expect("has it already"), Claim::Kept);
    assert_eq!(cluster.node(node).await, Some(record("1")), "it is written once");
}

pub(crate) async fn test_one_of_two_that_race_for_a_claim_wins(cluster: &impl Cluster) {
    let clients = [cluster.join().await, cluster.join().await];
    for _ in 0..10 {
        let node = new_node(cluster);
        let shelf = clients[0].shelf_register(new_shelf(cluster)).await.expect("registers it").id;
        let tasks = clients.clone().map(|meta| {
            compio::runtime::spawn(async move {
                (meta.node_claim(node, record("1")).await, meta.shelf_claim(shelf, node).await)
            })
        });
        let mut wins = (0, 0);
        for task in tasks {
            let (node_claim, shelf_claim) = task.await.expect("no panic");
            match node_claim {
                Ok(_) => wins.0 += 1,
                Err(error) => assert!(matches!(error, Error::NodeClaimed { .. }), "{error}"),
            }
            match shelf_claim {
                Ok(_) => wins.1 += 1,
                error => assert_shelf_claimed(error, node),
            }
        }
        assert_eq!(wins, (1, 1));
    }
}

pub(crate) async fn test_claims_go_away_when_their_owner_gives_them_up(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let (node, other_node) = (new_node(cluster), new_node(cluster));
    let registered = owner.shelf_register(new_shelf(cluster)).await.expect("registers it");
    for _ in 0..2 {
        owner.node_claim(node, record("1")).await.expect("claims it");
        owner.shelf_claim(registered.id, node).await.expect("claims it");
    }
    owner.node_report(node, node_stats(1)).await.expect("has it");
    owner.shelf_report(registered.id, shelf_stats(1)).await.expect("has it");
    owner.close().await.expect("closes");

    assert_eq!(cluster.node(node).await, None);
    assert_eq!(cluster.stats(node, registered.id).await, (None, None));
    other.node_claim(node, record("3")).await.expect("the node is free");
    other.shelf_claim(registered.id, other_node).await.expect("the shelf is free");
    assert_eq!(cluster.shelf(registered.id).await, Some(registered));
}

pub(crate) async fn test_closing_leaves_the_claims_of_others_alone(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let (node, other_node) = (new_node(cluster), new_node(cluster));
    let shelf = owner.shelf_register(new_shelf(cluster)).await.expect("registers it").id;
    owner.node_claim(node, record("1")).await.expect("claims it");
    owner.shelf_claim(shelf, node).await.expect("claims it");
    owner.node_report(node, node_stats(1)).await.expect("has it");
    owner.shelf_report(shelf, shelf_stats(1)).await.expect("has it");
    assert!(other.node_claim(node, record("2")).await.is_err());
    assert_shelf_claimed(other.shelf_claim(shelf, other_node).await, node);
    for _ in 0..2 {
        other.close().await.expect("closes, also when it has closed already");
    }

    assert_eq!(cluster.node(node).await, Some(record("1")));
    assert_eq!(cluster.stats(node, shelf).await, (Some(node_stats(1)), Some(shelf_stats(1))));
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("has it still"), Claim::Kept);
}

pub(crate) async fn test_a_single_shelf_is_given_up(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let (node, other_node) = (new_node(cluster), new_node(cluster));
    let mut shelves = Vec::new();
    owner.node_claim(node, record("1")).await.expect("claims it");
    owner.node_report(node, node_stats(1)).await.expect("has it");
    for _ in 0..2 {
        let shelf = owner.shelf_register(new_shelf(cluster)).await.expect("registers it").id;
        owner.shelf_claim(shelf, node).await.expect("claims it");
        owner.shelf_report(shelf, shelf_stats(1)).await.expect("has it");
        shelves.push(shelf);
    }
    for _ in 0..2 {
        owner.shelf_release(shelves[0]).await.expect("gives it up, also when it has done so already");
    }

    assert_eq!(cluster.stats(node, shelves[0]).await, (Some(node_stats(1)), None));
    assert_eq!(cluster.stats(node, shelves[1]).await.1, Some(shelf_stats(1)));
    assert_eq!(other.shelf_claim(shelves[0], other_node).await.expect("is free"), Claim::New);
    assert_shelf_claimed(other.shelf_claim(shelves[1], other_node).await, node);
    assert_shelf_claimed(owner.shelf_claim(shelves[0], node).await, other_node);
    assert_eq!(owner.shelf_claims().await.expect("lists them"), [shelves[1]]);
    assert_eq!(other.shelf_claims().await.expect("lists them"), [shelves[0]]);
}

pub(crate) async fn test_only_the_owner_of_a_shelf_can_give_it_up(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let node = new_node(cluster);
    let shelf = owner.shelf_register(new_shelf(cluster)).await.expect("registers it").id;
    owner.shelf_claim(shelf, node).await.expect("claims it");
    owner.shelf_report(shelf, shelf_stats(1)).await.expect("has it");
    other.shelf_release(shelf).await.expect("has nothing to give up");
    assert_eq!(cluster.stats(node, shelf).await.1, Some(shelf_stats(1)));
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("has it still"), Claim::Kept);

    owner.shelf_release(shelf).await.expect("gives it up");
    assert_eq!(owner.shelf_claim(shelf, node).await.expect("is free"), Claim::New);
}

fn node_stats(shelves: u32) -> NodeStats {
    NodeStats { ssd: DiskStats { shelves, ..DiskStats::default() }, hdd: DiskStats::default() }
}

fn shelf_stats(volumes: u64) -> ShelfStats {
    ShelfStats { status: ShelfStatus::Full, total_bytes: 10, free_bytes: 0, volumes }
}

pub(crate) async fn test_stats_are_reported_by_the_owner_only(cluster: &impl Cluster) {
    let (owner, other) = (cluster.join().await, cluster.join().await);
    let node = new_node(cluster);
    let shelf = owner.shelf_register(new_shelf(cluster)).await.expect("registers it").id;
    let refused = |result: Result<(), Error>| {
        assert!(matches!(result, Err(Error::NotClaimed { .. })), "{result:?}");
    };
    refused(owner.node_report(node, node_stats(1)).await);
    refused(owner.shelf_report(shelf, shelf_stats(1)).await);
    assert_eq!(cluster.stats(node, shelf).await, (None, None));

    owner.node_claim(node, record("1")).await.expect("claims it");
    owner.shelf_claim(shelf, node).await.expect("claims it");
    for number in [1, 2] {
        owner.node_report(node, node_stats(number)).await.expect("has it");
        owner.shelf_report(shelf, shelf_stats(number.into())).await.expect("has it");
    }
    refused(other.node_report(node, node_stats(3)).await);
    refused(other.shelf_report(shelf, shelf_stats(3)).await);
    assert_eq!(cluster.stats(node, shelf).await, (Some(node_stats(2)), Some(shelf_stats(2))));
    assert_eq!(cluster.node(node).await, Some(record("1")), "stats leave the claim alone");
}

pub(crate) async fn test_a_shelf_is_found_once_it_is_registered(cluster: &impl Cluster) {
    let (first, second) = (cluster.join().await, cluster.join().await);
    let shelf = new_shelf(cluster);
    assert_eq!(second.shelf_find(shelf.uuid).await.expect("looks"), None);
    let registered = Some(first.shelf_register(shelf.clone()).await.expect("registers it"));
    assert_eq!(first.shelf_find(shelf.uuid).await.expect("looks"), registered);
    // Although it remembers that there was none
    assert_eq!(second.shelf_find_fresh(shelf.uuid).await.expect("looks"), registered);
    soon(async || second.shelf_find(shelf.uuid).await.expect("looks") == registered).await;
}

pub(crate) async fn test_a_config_is_the_same_for_all(cluster: &impl Cluster) {
    let (first, second) = (cluster.join().await, cluster.join().await);
    assert!(second.config_get(AUTO_REGISTER_SHELVES).await.expect("has a default"));
    for value in [false, true] {
        first.config_set(AUTO_REGISTER_SHELVES, value).await.expect("sets it");
        // Whoever joins leaves it as it is
        cluster.join().await;
        assert_eq!(first.config_get(AUTO_REGISTER_SHELVES).await.expect("reads it"), value);
        soon(async || second.config_get(AUTO_REGISTER_SHELVES).await.expect("reads it") == value).await;
    }
}

pub(crate) async fn test_only_one_process_is_the_compactor(cluster: &impl Cluster) {
    let (first, second) = (cluster.join().await, cluster.join().await);
    assert_eq!(first.compactor_claim().await.expect("is free"), Claim::New);
    assert_eq!(first.compactor_claim().await.expect("has it already"), Claim::Kept);
    let refused = second.compactor_claim().await;
    assert!(matches!(refused, Err(Error::CompactorClaimed)), "{refused:?}");
    first.close().await.expect("closes");
    assert_eq!(second.compactor_claim().await.expect("is free again"), Claim::New);
}
