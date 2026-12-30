use std::fs;
use std::path::Path;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;

const SHELF: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("a temporary directory")
}

async fn uuid_find(dir: impl AsRef<Path>) -> Result<Option<Uuid>, Error> {
    Shelf::uuid_find(&Directory::open(dir.as_ref()).await?).await
}

async fn uuid_create(dir: impl AsRef<Path>) -> Result<Uuid, Error> {
    Shelf::uuid_create(&Directory::open(dir.as_ref()).await?).await
}

#[compio::test]
async fn test_a_directory_keeps_its_uuid_also_as_a_shelf_and_elsewhere() {
    let temp = temp_dir();
    let (dir, moved, other) =
        (temp.path().join("disk1"), temp.path().join("moved"), temp.path().join("disk2"));
    fs::create_dir(&dir).expect("creates it");
    fs::create_dir(&other).expect("creates it");
    assert_eq!(uuid_find(&dir).await.expect("reads it"), None);
    assert_eq!(fs::read_dir(&dir).expect("lists it").count(), 0, "something was written");

    let uuid = uuid_create(&dir).await.expect("creates it");
    assert_eq!(fs::read_to_string(dir.join(UUID)).expect("reads it"), format!("{uuid}\n"));
    let shelf = Shelf::open(&dir, ShelfOptions { uuid, ..SHELF }).await.expect("may become a shelf");
    fs::rename(&dir, &moved).expect("moves it");
    assert_eq!(uuid_create(&moved).await.expect("also while it is open"), uuid);
    assert_eq!(uuid_find(&moved).await.expect("reads it"), Some(uuid));
    drop(shelf);
    assert_ne!(uuid_create(&other).await.expect("creates it"), uuid);
}

#[compio::test]
async fn test_a_shelf_without_the_file_has_the_uuid_it_was_created_with() {
    let temp = temp_dir();
    drop(Shelf::open(temp.path(), SHELF).await.expect("creates it"));
    assert_eq!(uuid_find(temp.path()).await.expect("reads it"), Some(SHELF.uuid));
    assert_eq!(uuid_create(temp.path()).await.expect("reads it"), SHELF.uuid);
    assert!(!temp.path().join(UUID).exists());
}

#[compio::test]
async fn test_a_directory_of_others_gets_no_uuid() {
    let temp = temp_dir();
    fs::create_dir(temp.path().join("photos")).expect("creates it");
    let error = uuid_create(temp.path()).await.expect_err("not a shelf");
    assert!(matches!(error, Error::NotAShelf { .. }), "{error}");
    assert_eq!(fs::read_dir(temp.path()).expect("lists it").count(), 1, "something was written");
    let error = uuid_create(temp.path().join("missing")).await.expect_err("isn't there");
    assert!(error.is_not_found(), "{error}");
}

#[compio::test]
async fn test_a_damaged_uuid_is_not_replaced() {
    for damaged in ["", "meow", "67e55044-10b1-426f-9247-bb680e5fe0c"] {
        let temp = temp_dir();
        fs::write(temp.path().join(UUID), damaged).expect("writes it");
        for result in [uuid_create(temp.path()).await.map(Some), uuid_find(temp.path()).await] {
            assert!(matches!(result, Err(Error::Invalid { .. })), "{damaged}: {result:?}");
        }
        assert_eq!(fs::read_to_string(temp.path().join(UUID)).expect("reads it"), damaged);
    }
}

#[test]
fn test_threads_that_create_it_at_once_get_the_same() {
    for _ in 0..20 {
        let temp = temp_dir();
        let create = || {
            let runtime = compio::runtime::Runtime::new().expect("a runtime");
            loop {
                match runtime.block_on(uuid_create(temp.path())) {
                    Err(Error::Locked { .. }) => std::thread::yield_now(),
                    uuid => return uuid.expect("creates it"),
                }
            }
        };
        let uuids = std::thread::scope(|scope| {
            [scope.spawn(create), scope.spawn(create), scope.spawn(create)]
                .map(|thread| thread.join().expect("doesn't panic"))
        });
        assert!(uuids.iter().all(|uuid| *uuid == uuids[0]), "{uuids:?}");
    }
}
