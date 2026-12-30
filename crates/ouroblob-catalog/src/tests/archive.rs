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
