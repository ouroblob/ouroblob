//! What every implementation must do. `catalog_tests!` runs all of it on one.

use super::*;
use crate::catalog::tests::Store;

pub(crate) async fn test_an_archive_is_registered_once(store: &impl Store) {
    let (first, second) = (store.join().await, store.join().await);
    let place = |prefix: &str| ArchivePlace {
        endpoint: "http://localhost:9000".to_owned(),
        bucket: format!("archive-{}", store.unique()),
        prefix: prefix.to_owned(),
    };
    let (place, other) = (place("a/"), place(""));
    let archive = first.archive_register(&place).await.expect("registers it");
    assert_eq!(archive.place, place);
    assert_eq!(second.archive_register(&place).await.expect("knows it"), archive);
    let other = second.archive_register(&other).await.expect("registers it");
    assert_ne!((other.shelf, other.uuid), (archive.shelf, archive.uuid));

    for read in [Read::Fresh, Read::Cached] {
        assert_eq!(second.archive_find(archive.shelf, read).await.expect("works"), Some(archive.clone()));
        assert_eq!(second.archive_find(ShelfId::new(u64::MAX), read).await.expect("works"), None);
    }
    let listed = second.archive_list().await.expect("works");
    assert!(listed.contains(&archive) && listed.contains(&other));

    // No disk ever gets the same id
    let disk = NewShelf {
        uuid: Uuid::new_v4(),
        disk: Disk::Ssd,
        zone: String::new(),
        capacity_bytes: 1,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    };
    let disk = store.records().await.shelf_register(disk).await.expect("registers it");
    assert!(![archive.shelf, other.shelf].contains(&disk.id));
}

pub(crate) async fn test_an_archive_changes_only_over_what_was_read(store: &impl Store) {
    let (first, second) = (store.join().await, store.join().await);
    let place = ArchivePlace {
        endpoint: "http://localhost:9000".to_owned(),
        bucket: format!("archive-{}", store.unique()),
        prefix: String::new(),
    };
    let new = first.archive_register(&place).await.expect("registers it");
    let next = ArchiveRecord { marks: vec![Uuid::from_u128(1)], ..new.clone() };
    for _ in 0..2 {
        // The second time, it was done before
        assert!(first.archive_change(&new, &next).await.expect("works"));
    }
    let other = ArchiveRecord { marks: vec![Uuid::from_u128(2)], ..new.clone() };
    assert!(!second.archive_change(&new, &other).await.expect("works"), "it has changed since");
    assert_eq!(second.archive_find(new.shelf, Read::Fresh).await.expect("works"), Some(next.clone()));

    // One that the cluster has left stays, but there is another one then
    let left = ArchiveRecord { is_left: true, ..next.clone() };
    assert!(second.archive_change(&next, &left).await.expect("works"));
    let another = first.archive_register(&place).await.expect("registers it");
    assert_ne!((another.shelf, another.uuid), (new.shelf, new.uuid));
    assert_eq!(first.archive_register(&place).await.expect("knows it"), another);
    assert!(first.archive_list().await.expect("works").contains(&left));
}

pub(crate) async fn test_the_volumes_of_an_archive_are_noted(store: &impl Store) {
    let catalog = store.join().await;
    let (shelf, other) = (ShelfId::new(store.unique()), ShelfId::new(store.unique()));
    let list = async || catalog.archived_list(shelf).await.expect("works");
    assert_eq!(list().await, []);
    for id in [2, 1, u64::MAX] {
        assert!(catalog.archived_create(shelf, VolumeId::new(id)).await.expect("works").is_some());
        assert!(catalog.archived_create(shelf, VolumeId::new(id)).await.expect("works").is_none());
    }
    assert!(catalog.archived_create(other, VolumeId::new(1)).await.expect("works").is_some());
    let mut volumes = list().await;
    assert_eq!(volumes.iter().map(|volume| volume.id.get()).collect::<Vec<_>>(), [1, 2, u64::MAX]);
    assert!(volumes.iter().all(|volume| volume.length.is_none() && volume.unused_ms.is_none()));

    volumes[0].length = Some(5);
    volumes[1].unused_ms = Some(7);
    for volume in &volumes[..2] {
        catalog.archived_change(shelf, *volume).await.expect("works");
    }
    assert_eq!(list().await, volumes);
    for _ in 0..2 {
        catalog.archived_delete(shelf, volumes[0].id).await.expect("works");
        // It doesn't come back
        catalog.archived_change(shelf, volumes[0]).await.expect("works");
    }
    assert_eq!(list().await, volumes[1..]);
}
