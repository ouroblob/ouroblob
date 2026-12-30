use std::fs;

use super::*;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("a temporary directory")
}

#[compio::test]
async fn test_open_creates_a_shelf_and_finds_it_again() {
    let temp = temp_dir();
    let dir = temp.path().join("disk1");
    let info = *Shelf::open(&dir, OPTIONS).await.expect("creates it").info();
    assert_eq!((info.id, info.uuid, info.disk), (OPTIONS.id, OPTIONS.uuid, OPTIONS.disk));
    assert_eq!(*Shelf::open(&dir, OPTIONS).await.expect("finds it").info(), info);
}

#[compio::test]
async fn test_open_takes_the_root_of_a_new_ext4_disk() {
    let temp = temp_dir();
    fs::create_dir(temp.path().join(LOST_AND_FOUND)).expect("creates it");
    Shelf::open(temp.path(), OPTIONS).await.expect("creates a shelf");
}

#[compio::test]
async fn test_open_refuses_a_directory_with_other_files() {
    let temp = temp_dir();
    fs::write(temp.path().join("notes.txt"), "mine").expect("writes it");
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("not a shelf");
    assert!(matches!(error, Error::NotAShelf { .. }), "{error}");
    assert!(!temp.path().join(LOCK).exists(), "leaves nothing behind");
}

#[compio::test]
async fn test_open_refuses_other_options_and_a_damaged_meta() {
    let temp = temp_dir();
    drop(Shelf::open(temp.path(), OPTIONS).await.expect("creates it"));
    for options in [
        ShelfOptions { id: ShelfId::new(2), ..OPTIONS },
        ShelfOptions { uuid: Uuid::from_u128(8), ..OPTIONS },
        ShelfOptions { disk: Disk::Hdd, ..OPTIONS },
    ] {
        let error = Shelf::open(temp.path(), options).await.expect_err("another shelf");
        assert!(matches!(error, Error::Mismatch { .. }), "{error}");
    }
    fs::write(temp.path().join(META), "damaged").expect("writes it");
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("damaged");
    assert!(matches!(error, Error::Invalid { .. }), "{error}");
}

#[compio::test]
async fn test_a_shelf_is_locked_until_its_last_clone_is_dropped() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let clone = shelf.clone();
    drop(shelf);
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("still open");
    assert!(matches!(error, Error::Locked { .. }), "{error}");
    drop(clone);
    Shelf::open(temp.path(), OPTIONS).await.expect("free again");
}

#[compio::test]
async fn test_an_empty_disk_that_should_have_a_shelf_is_refused() {
    let temp = temp_dir();
    let options = ShelfOptions { create: false, ..OPTIONS };
    let error = Shelf::open(temp.path(), options).await.expect_err("the data is gone");
    assert!(matches!(error, Error::Missing { .. }), "{error}");
    drop(Shelf::open(temp.path(), OPTIONS).await.expect("creates it"));
    Shelf::open(temp.path(), options).await.expect("it is there now");
}

#[compio::test]
async fn test_a_missing_directory_that_should_have_a_shelf_is_refused() {
    let temp = temp_dir();
    let dir = temp.path().join("disk1");
    let error = Shelf::open(&dir, ShelfOptions { create: false, ..OPTIONS }).await.expect_err("missing");
    assert!(matches!(error, Error::Missing { .. }), "{error}");
    assert!(!dir.exists(), "creates nothing");
}
