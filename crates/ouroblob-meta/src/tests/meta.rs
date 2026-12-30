//! What every implementation must do. `meta_tests!` runs all of it on one.

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;

use super::*;

/// A store of the cluster state that processes can join.
pub(crate) trait Cluster {
    type Meta: Meta + Clone + 'static;

    /// Starts a process.
    async fn join(&self) -> Self::Meta;

    /// Ends a process, and with it its session.
    async fn leave(&self, meta: Self::Meta);

    /// Reads a shelf by its id.
    async fn shelf(&self, id: ShelfId) -> Option<ShelfRecord>;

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

macro_rules! meta_tests {
    ($cluster:expr, $(#[$attr:meta])+) => {
        crate::meta::tests::meta_tests! { @each $cluster, { $(#[$attr])+ },
            test_a_shelf_keeps_its_id_and_what_was_registered
            test_the_state_changes_and_the_index_still_finds_the_shelf
            test_an_unknown_shelf_has_no_state
            test_a_shelf_is_found_once_it_is_registered
        }
    };
    (@each $cluster:expr, $attrs:tt, $($name:ident)+) => {
        $(crate::meta::tests::meta_tests! { @one $cluster, $attrs, $name })+
    };
    (@one $cluster:expr, { $(#[$attr:meta])+ }, $name:ident) => {
        $(#[$attr])+
        async fn $name() {
            crate::meta::tests::$name(&$cluster).await;
        }
    };
}
pub(crate) use meta_tests;

pub(crate) async fn test_a_shelf_keeps_its_id_and_what_was_registered(cluster: &impl Cluster) {
    let shelf = new_shelf(cluster);
    let first = cluster.join().await;
    let registered = first.register_shelf(shelf.clone()).await.expect("registers it");
    assert_ne!(registered.id.get(), 0);
    assert_ne!(registered.created_ms, 0);
    assert_eq!((registered.state, &registered.shelf), (ShelfState::Registered, &shelf));
    cluster.leave(first).await;

    let second = cluster.join().await;
    let moved = NewShelf { zone: "b".into(), device: "sdb".into(), ..shelf };
    assert_eq!(second.register_shelf(moved).await.expect("finds it"), registered);
    assert_eq!(cluster.shelf(registered.id).await, Some(registered));
}

pub(crate) async fn test_the_state_changes_and_the_index_still_finds_the_shelf(cluster: &impl Cluster) {
    let meta = cluster.join().await;
    let mut shelf = meta.register_shelf(new_shelf(cluster)).await.expect("registers it");
    for state in [ShelfState::Active, ShelfState::Active, ShelfState::Draining, ShelfState::Removed] {
        meta.set_shelf_state(shelf.shelf.uuid, state).await.expect("changes it");
        shelf.state = state;
        assert_eq!(cluster.shelf(shelf.id).await.as_ref(), Some(&shelf));
    }
    assert_eq!(meta.register_shelf(shelf.shelf.clone()).await.expect("finds it"), shelf);
}

pub(crate) async fn test_an_unknown_shelf_has_no_state(cluster: &impl Cluster) {
    let uuid = new_shelf(cluster).uuid;
    let result = cluster.join().await.set_shelf_state(uuid, ShelfState::Active).await;
    assert!(matches!(result, Err(Error::UnknownShelf { uuid: unknown }) if unknown == uuid), "{result:?}");
}

pub(crate) async fn test_a_shelf_is_found_once_it_is_registered(cluster: &impl Cluster) {
    let (first, second) = (cluster.join().await, cluster.join().await);
    let shelf = new_shelf(cluster);
    assert_eq!(second.find_shelf(shelf.uuid).await.expect("looks"), None);
    let registered = first.register_shelf(shelf.clone()).await.expect("registers it");
    assert_eq!(second.find_shelf(shelf.uuid).await.expect("looks"), Some(registered));
}
