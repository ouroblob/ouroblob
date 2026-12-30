//! What every implementation must do. `catalog_tests!` runs all of it on one.

use super::*;
use crate::catalog::tests::Store;

fn group(shelves: u64, created_ms: u64) -> GroupRecord {
    let volume = |number| GroupVolume {
        shelf: ShelfId::new(shelves.wrapping_add(number)),
        volume: VolumeId::new(7),
        length: 100 + number,
    };
    let (data, parity) = ((0..4).map(volume).collect(), (4..6).map(volume).collect());
    GroupRecord { id: Uuid::from_u64_pair(shelves, created_ms), created_ms, data, parity }
}

pub(crate) async fn test_a_group_is_found_by_each_of_its_volumes(store: &impl Store<Catalog: Groups>) {
    let (first, second) = (store.join().await, store.join().await);
    let group = group(store.unique().wrapping_mul(8), 5);
    let find = async |shelf, volume| {
        second.group_find(shelf, VolumeId::new(volume), Read::Fresh).await.expect("works")
    };
    let is_listed = async || second.group_list().await.expect("works").contains(&group);
    let last = group.parity[1].shelf;
    assert_eq!((find(last, 7).await, is_listed().await), (None, false));
    for _ in 0..2 {
        first.group_create(&group).await.expect("creates it");
    }
    for (number, volume) in group.volumes().enumerate() {
        assert_eq!(find(volume.shelf, 7).await.as_ref(), Some(&group));
        assert_eq!(group.number_of(volume.shelf, volume.volume), Some(number));
    }
    assert_eq!((find(last, 8).await, is_listed().await), (None, true));
    for _ in 0..2 {
        first.group_delete(group.id).await.expect("deletes it");
        assert_eq!((find(last, 7).await, is_listed().await), (None, false));
    }
}

pub(crate) async fn test_all_groups_are_listed(store: &impl Store<Catalog: Groups>) {
    let catalog = store.join().await;
    let groups: Vec<_> =
        (0..20).map(|created_ms| group(store.unique().wrapping_mul(8), created_ms)).collect();
    for group in &groups {
        catalog.group_create(group).await.expect("creates it");
    }
    let listed = catalog.group_list().await.expect("lists them");
    for group in &groups {
        assert!(listed.contains(group), "{group:?}");
        catalog.group_delete(group.id).await.expect("deletes it");
    }
}
