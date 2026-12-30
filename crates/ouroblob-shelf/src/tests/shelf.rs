use std::fs;

use bytes::Bytes;
use futures_util::FutureExt;

use super::*;
use crate::lock::LOCK;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

/// Creates a volume and closes it.
async fn closed_volume(shelf: &Shelf) -> VolumeId {
    let volume = shelf.volume_create().await.expect("creates one");
    let id = volume.id();
    volume.close().await.expect("closes it");
    id
}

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
async fn test_open_refuses_a_directory_with_directories_of_others() {
    let temp = temp_dir();
    fs::create_dir(temp.path().join("photos")).expect("creates it");
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("not a shelf");
    assert!(matches!(error, Error::NotAShelf { .. }), "{error}");
    assert!(!temp.path().join(LOCK).exists(), "leaves nothing behind");
}

#[compio::test]
async fn test_open_refuses_volumes_without_a_meta() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    shelf.volume_create().await.expect("creates a volume");
    drop(shelf);
    fs::remove_file(temp.path().join(META)).expect("removes it");
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("lost its meta");
    assert!(matches!(error, Error::NotAShelf { .. }), "{error}");
}

#[compio::test]
async fn test_a_shelf_is_found_without_opening_it() {
    let temp = temp_dir();
    let dir = temp.path().join("disk1");
    fs::create_dir(&dir).expect("creates it");
    let find = async || Shelf::find(&Directory::open(&dir).await.expect("opens it")).await;
    assert_eq!(find().await.expect("could be one"), None);
    assert_eq!(fs::read_dir(&dir).expect("lists it").count(), 0, "something was written");
    fs::create_dir(dir.join("photos")).expect("creates it");
    let error = find().await.expect_err("not a shelf");
    assert!(matches!(error, Error::NotAShelf { .. }), "{error}");
    fs::remove_dir(dir.join("photos")).expect("removes it");

    let shelf = Shelf::open(&dir, OPTIONS).await.expect("creates it");
    assert_eq!(find().await.expect("also while it is open"), Some(*shelf.info()));
    fs::write(dir.join(META), "damaged").expect("writes it");
    let error = find().await.expect_err("damaged");
    assert!(matches!(error, Error::Invalid { .. }), "{error}");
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

#[test]
fn test_threads_with_clones_get_different_volumes() {
    let temp = temp_dir();
    let run = || compio::runtime::Runtime::new().expect("a runtime");
    let shelf = run().block_on(Shelf::open(temp.path(), OPTIONS)).expect("creates it");
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let shelf = shelf.clone();
            std::thread::spawn(move || {
                run().block_on(async {
                    let mut numbers = Vec::new();
                    for _ in 0..10 {
                        numbers.push(shelf.volume_create().await.expect("creates one").id().get());
                    }
                    numbers
                })
            })
        })
        .collect();
    let mut numbers: Vec<u64> =
        threads.into_iter().flat_map(|thread| thread.join().expect("the thread ends")).collect();
    numbers.sort_unstable();
    assert_eq!(numbers, (1..=40).collect::<Vec<u64>>());
}

#[compio::test]
async fn test_numbers_go_on_after_the_highest_file_also_in_the_trash() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    for expected in 1..=3 {
        assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), expected);
    }
    drop(shelf);
    fs::rename(temp.path().join("volumes/3.vol"), temp.path().join("trash/3.vol")).expect("moves it");
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), 4);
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

#[compio::test]
async fn test_open_finishes_a_creation_that_was_cut_off() {
    // What there is after each step
    let steps = [LOCK, VOLUMES, TRASH, INDEX, NEW_META];
    for done in 0..=steps.len() {
        let temp = temp_dir();
        for step in &steps[..done] {
            let path = temp.path().join(step);
            match *step {
                VOLUMES | TRASH | INDEX => fs::create_dir(path).expect("creates it"),
                _ => fs::write(path, "cut off").expect("writes it"),
            }
        }
        let error = Shelf::open(temp.path(), ShelfOptions { create: false, ..OPTIONS }).await;
        assert!(matches!(error, Err(Error::Missing { .. })), "after {done} steps: {error:?}");
        let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("finishes it");
        assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), 1);
        assert!(!temp.path().join(NEW_META).exists());
    }
}

#[compio::test]
async fn test_open_works_through_a_link() {
    let temp = temp_dir();
    let link = temp.path().join("link");
    fs::create_dir(temp.path().join("disk1")).expect("creates it");
    std::os::unix::fs::symlink("disk1", &link).expect("links it");
    let shelf = Shelf::open(&link, OPTIONS).await.expect("creates a shelf");
    shelf.volume_create().await.expect("creates a volume");
    assert!(temp.path().join("disk1/volumes/1.vol").exists());
}

#[compio::test]
async fn test_other_names_are_ignored_and_unfinished_volumes_removed() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    closed_volume(&shelf).await;
    drop(shelf);
    let write = |name: &str| fs::write(temp.path().join(name), "mine").expect("writes it");
    let others = ["volumes/notes.txt", "volumes/007.vol", "trash/x.vol", "trash/11"];
    others.into_iter().for_each(write);
    // The next one, and the last one that could have been created
    let unfinished = ["volumes/2.vol.new", "volumes/16.vol.new"];
    unfinished.into_iter().for_each(write);

    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    assert_eq!(shelf.stats().await.expect("has some").volumes, 1);
    assert!(unfinished.iter().all(|name| !temp.path().join(name).exists()));
    assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), 2);
    assert!(others.iter().all(|name| temp.path().join(name).exists()), "the others stay");
}

#[compio::test]
async fn test_all_volumes_are_found_again_after_any_number_of_them() {
    let temp = temp_dir();
    for count in 0..40 {
        let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
        let ids: Vec<_> = shelf.volume_ids().iter().map(|id| id.get()).collect();
        assert_eq!(ids, (1..=count).filter(|number| number % 3 != 0).collect::<Vec<_>>());
        let id = closed_volume(&shelf).await;
        assert_eq!(id.get(), count + 1);
        if id.get() % 3 == 0 {
            shelf.volume_delete(id).await.expect("deletes it");
        }
    }
}

#[compio::test]
async fn test_open_refuses_a_shelf_whose_list_of_volumes_is_missing_or_damaged() {
    let temp = temp_dir();
    drop(Shelf::open(temp.path(), OPTIONS).await.expect("creates it"));
    let list = temp.path().join("index/volumes.list");
    fs::write(&list, "damaged").expect("writes it");
    for reason in ["wrong length", "it is missing"] {
        let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("nobody knows its volumes");
        assert!(matches!(error, Error::Invalid { reason: found, .. } if found == reason), "{error}");
        let _ = fs::remove_file(&list);
    }
}

#[compio::test]
async fn test_a_volume_that_cannot_be_created_leaves_nothing() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    // A directory in its place makes the rename fail
    let taken = temp.path().join("volumes/1.vol");
    fs::create_dir(&taken).expect("creates it");
    let error = shelf.volume_create().await.expect_err("the name is taken");
    assert!(matches!(error, Error::Io { .. }), "{error}");
    assert!(!temp.path().join("volumes/1.vol.new").exists());
    assert_eq!(shelf.volume_create().await.expect("the next one works").id().get(), 2);
}

/// The paths of all files in `dir`, and their lengths.
fn files(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).expect("lists it") {
        let path = entry.expect("lists it").path();
        if path.is_dir() {
            files.extend(self::files(&path));
        } else {
            files.push((path.clone(), fs::metadata(&path).expect("is there").len()));
        }
    }
    files.sort();
    files
}

/// As when another disk is mounted over an open one.
#[compio::test]
async fn test_an_open_shelf_stays_in_its_directory_when_another_takes_its_path() {
    let temp = temp_dir();
    let (dir, old, other) = (temp.path().join("disk"), temp.path().join("old"), temp.path().join("other"));
    drop(Shelf::open(&other, OPTIONS).await.expect("creates it"));
    let shelf = Shelf::open(&dir, OPTIONS).await.expect("creates it");
    let first = closed_volume(&shelf).await;
    fs::rename(&dir, &old).expect("moves it");
    fs::rename(&other, &dir).expect("moves it");
    let before = files(&dir);

    let volume = shelf.volume_create().await.expect("creates one");
    let data = Bytes::from_static(b"meow");
    let offset = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await.expect("writes it");
    volume.close().await.expect("closes it");
    let reader = shelf.volume_open(offset.volume).await.expect("opens it");
    assert_eq!(reader.read(offset).await.expect("reads it"), data);
    shelf.volume_delete(first).await.expect("deletes it");
    assert_eq!(shelf.stats().await.expect("has some").volumes, 1);
    let volumes = shelf.volume_list().await.expect("lists them");
    assert_eq!(volumes.iter().map(|volume| volume.id).collect::<Vec<_>>(), [offset.volume]);

    assert_eq!(files(&dir), before, "the other one has changed");
    assert!(old.join("volumes/2.vol").exists() && old.join("trash/1.vol").exists());
    let error = Shelf::open(&old, OPTIONS).await.expect_err("is still open");
    assert!(matches!(error, Error::Locked { .. }), "{error}");
    drop((shelf, reader));
    Shelf::open(&old, OPTIONS).await.expect("is whole");
}

/// As when a disk is taken away right after somebody has looked which one it is.
#[compio::test]
async fn test_nothing_is_written_to_what_takes_the_path_of_an_open_directory() {
    let temp = temp_dir();
    let (dir, old) = (temp.path().join("disk"), temp.path().join("old"));
    fs::create_dir(&dir).expect("creates it");
    let opened = async || Directory::open(&dir).await.expect("opens it");
    let (first, second) = (opened().await, opened().await);
    fs::rename(&dir, &old).expect("moves it");
    fs::create_dir(&dir).expect("creates it");

    let uuid = Shelf::uuid_create(&first).await.expect("creates it");
    let shelf = Shelf::open_in(second, ShelfOptions { uuid, ..OPTIONS }).await.expect("creates a shelf");
    closed_volume(&shelf).await;
    shelf.stats().await.expect("has some");
    assert_eq!(fs::read_dir(&dir).expect("lists it").count(), 0, "something was written");
    assert!(old.join(META).exists() && old.join("volumes/1.vol").exists());
}

#[compio::test]
async fn test_a_new_volume_never_replaces_one_that_is_there() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let other = temp.path().join("volumes/1.vol");
    fs::write(&other, "mine").expect("writes it");
    let error = shelf.volume_create().await.expect_err("there is one");
    assert!(matches!(error, Error::Io { .. }), "{error}");
    assert_eq!(fs::read(&other).expect("is still there"), b"mine");
    assert!(shelf.load().failing, "others go elsewhere");
}

#[compio::test]
async fn test_stats_have_the_space_and_the_number_of_volumes() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let stats = shelf.stats().await.expect("has some");
    assert_eq!(stats.volumes, 0);
    assert!(stats.total_bytes > 0);
    assert!(stats.free_bytes <= stats.total_bytes, "{stats:?}");
    assert!((1..=stats.total_bytes).contains(&shelf.load().free_bytes));
    for _ in 0..3 {
        closed_volume(&shelf).await;
    }
    assert_eq!(shelf.stats().await.expect("has some").volumes, 3);
    shelf.volume_delete(VolumeId::new(2)).await.expect("deletes it");
    assert_eq!(shelf.stats().await.expect("has some").volumes, 2);
}

#[compio::test]
async fn test_a_deleted_volume_is_in_the_trash_and_its_number_stays_taken() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let id = closed_volume(&shelf).await;
    let content = fs::read(temp.path().join("volumes/1.vol")).expect("reads it");
    shelf.volume_delete(id).await.expect("deletes it");
    assert!(!temp.path().join("volumes/1.vol").exists());
    assert_eq!(fs::read(temp.path().join("trash/1.vol")).expect("reads it"), content);
    shelf.volume_delete(id).await.expect("may be repeated");

    drop(shelf);
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    shelf.volume_delete(id).await.expect("may be repeated later");
    assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), 2);
}

#[compio::test]
async fn test_deleting_an_unknown_volume_is_an_error() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    shelf.volume_create().await.expect("creates one");
    let error = shelf.volume_delete(VolumeId::new(2)).await.expect_err("unknown");
    assert!(matches!(error, Error::NoVolume { id, .. } if id.get() == 2), "{error}");
}

#[compio::test]
async fn test_a_delete_that_left_both_names_is_finished() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let id = closed_volume(&shelf).await;
    let (path, trashed) = (temp.path().join("volumes/1.vol"), temp.path().join("trash/1.vol"));
    fs::hard_link(&path, &trashed).expect("links it");
    shelf.volume_delete(id).await.expect("finishes it");
    assert!(!path.exists() && trashed.exists());
}

#[test]
fn test_threads_with_clones_create_and_delete_at_once() {
    let temp = temp_dir();
    let run = || compio::runtime::Runtime::new().expect("a runtime");
    let shelf = run().block_on(Shelf::open(temp.path(), OPTIONS)).expect("creates it");
    // All threads delete this one, too
    let shared = run().block_on(closed_volume(&shelf));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let shelf = shelf.clone();
            std::thread::spawn(move || {
                run().block_on(async {
                    shelf.volume_delete(shared).await.expect("deletes it, or finds it deleted");
                    for number in 0..10 {
                        let id = closed_volume(&shelf).await;
                        if number % 2 == 0 {
                            shelf.volume_delete(id).await.expect("deletes it");
                        }
                        shelf.stats().await.expect("has some");
                    }
                })
            })
        })
        .collect();
    // The threads still have it open
    drop(shelf);
    for thread in threads {
        thread.join().expect("the thread ends");
    }
    run().block_on(async {
        let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
        assert_eq!(shelf.stats().await.expect("has some").volumes, 20);
        assert_eq!(shelf.volume_create().await.expect("creates one").id().get(), 42);
    });
}

#[compio::test]
async fn test_a_volume_is_read_while_it_is_written_and_after() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates one");
    let data = Bytes::from_static(b"meow");
    let write = || volume.write(Bytes::from_static(b"photos/cat.jpg"), data.clone(), crc32c::crc32c(&data));
    let first = write().await.expect("writes it");
    assert_eq!(first.to_string(), "1:1:4096");

    let reader = shelf.volume_open(volume.id()).await.expect("opens it");
    assert_eq!(reader.read(first).await.expect("reads it"), data);
    let second = write().await.expect("writes it");
    assert_eq!(reader.read(second).await.expect("sees what came later"), data);
    let error = reader.write(Bytes::new(), Bytes::new(), 0).await.expect_err("is only for reading");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");

    volume.close().await.expect("closes it");
    drop(shelf);
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    let reader = shelf.volume_open(first.volume).await.expect("opens it");
    assert_eq!(reader.read(second).await.expect("reads it"), data);
}

#[compio::test]
async fn test_opening_an_unknown_or_deleted_volume_is_an_error() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let deleted = closed_volume(&shelf).await;
    shelf.volume_delete(deleted).await.expect("deletes it");
    for id in [deleted, VolumeId::new(2)] {
        let error = shelf.volume_open(id).await.expect_err("isn't there");
        assert!(matches!(error, Error::NoVolume { .. }), "{error}");
    }
}

#[compio::test]
async fn test_volumes_are_listed_by_id() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let mut open = Vec::new();
    for number in 1..=11 {
        if number % 2 == 0 {
            open.push(shelf.volume_create().await.expect("creates one"));
        } else {
            closed_volume(&shelf).await;
        }
    }
    shelf.volume_delete(VolumeId::new(3)).await.expect("deletes it");
    fs::write(temp.path().join("volumes/notes.txt"), "mine").expect("writes it");

    let volumes = shelf.volume_list().await.expect("lists them");
    let ids: Vec<_> = volumes.iter().map(|volume| volume.id.get()).collect();
    assert_eq!(ids, [1, 2, 4, 5, 6, 7, 8, 9, 10, 11]);
    for volume in volumes {
        let closed = volume.id.get() % 2 == 1;
        assert_eq!((volume.closed, volume.len), (closed, if closed { 8192 } else { 4096 }), "{volume:?}");
    }
}

#[compio::test]
async fn test_a_volume_that_is_written_to_is_not_deleted() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates one");
    let id = volume.id();
    let error = shelf.volume_delete(id).await.expect_err("isn't closed");
    assert!(matches!(error, Error::NotClosed { .. }), "{error}");
    assert_eq!(shelf.stats().await.expect("has some").volumes, 1);

    // As after a crash: nobody can close it any more
    drop((volume, shelf));
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    assert!(!shelf.volume_list().await.expect("lists them")[0].closed);
    shelf.volume_delete(id).await.expect("nobody writes to it");
    assert_eq!(shelf.volume_list().await.expect("lists them"), []);
}

#[compio::test]
async fn test_volumes_count_as_written_until_they_are_closed_or_dropped() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let first = shelf.volume_create().await.expect("creates one");
    let second = shelf.clone().volume_create().await.expect("creates one");
    let _reader = shelf.volume_open(first.id()).await.expect("opens it");
    assert_eq!(shelf.load().writing, 2);
    first.close().await.expect("closes it");
    assert_eq!(shelf.load().writing, 1);
    drop(second);
    assert_eq!(shelf.load().writing, 0);
}

#[test]
fn test_a_reserved_volume_counts_as_written_and_any_thread_may_create_it() {
    let temp = temp_dir();
    let run = || compio::runtime::Runtime::new().expect("a runtime");
    let shelf = run().block_on(Shelf::open(temp.path(), OPTIONS)).expect("creates it");
    let (first, second) = (shelf.volume_reserve(), shelf.volume_reserve());
    assert_eq!(first.shelf().info(), shelf.info());
    assert_eq!(shelf.load().writing, 2);
    drop(first);
    assert_eq!(shelf.load().writing, 1);

    let clone = shelf.clone();
    let thread = std::thread::spawn(move || {
        run().block_on(async {
            let volume = second.volume_create().await.expect("creates it");
            assert_eq!((volume.id().get(), clone.load().writing), (1, 1));
            volume.close().await.expect("closes it");
        });
    });
    thread.join().expect("the thread ends");
    assert_eq!(shelf.load().writing, 0);
}

/// Whether another process could open the shelf in `dir` right now.
fn is_locked(dir: &Path) -> bool {
    let file = fs::File::open(dir.join(LOCK)).expect("opens it");
    matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock))
}

#[compio::test]
async fn test_a_shelf_is_locked_while_a_volume_is_written_to() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let reservation = shelf.volume_reserve();
    drop(shelf);
    assert!(is_locked(temp.path()), "a volume is reserved");
    let volume = reservation.volume_create().await.expect("creates it");
    let error = Shelf::open(temp.path(), OPTIONS).await.expect_err("still written to");
    assert!(matches!(error, Error::Locked { .. }), "{error}");
    volume.close().await.expect("closes it");
    assert!(!is_locked(temp.path()));
}

#[compio::test]
async fn test_a_shelf_is_locked_until_a_cancelled_close_is_done() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates one");
    drop(shelf);
    assert!(volume.close().now_or_never().is_none(), "it is not done yet");
    assert!(is_locked(temp.path()), "its task still writes");
    let shelf = loop {
        match Shelf::open(temp.path(), OPTIONS).await {
            Err(Error::Locked { .. }) => {}
            result => break result.expect("opens it"),
        }
    };
    assert!(shelf.volume_list().await.expect("lists them")[0].closed);
}

#[compio::test]
async fn test_a_volume_that_is_only_read_leaves_the_shelf_unlocked() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let id = closed_volume(&shelf).await;
    let _reader = shelf.volume_open(id).await.expect("opens it");
    drop(shelf);
    assert!(!is_locked(temp.path()));
}

#[compio::test]
async fn test_a_probe_that_was_cut_off_is_no_file_of_others() {
    let temp = temp_dir();
    fs::write(temp.path().join(PROBE), "cut off").expect("writes it");
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates a shelf");
    shelf.stats().await.expect("has some");
    assert!(!temp.path().join(PROBE).exists());
}

#[compio::test]
async fn test_the_trash_is_emptied_of_old_volumes_but_for_the_highest_number() {
    let temp = temp_dir();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let clean = async |min_age| shelf.trash_clean(min_age).await.expect("works");
    let trashed = || fs::read_dir(temp.path().join("trash")).expect("lists it").count();
    assert_eq!(clean(Duration::ZERO).await, 0);
    for _ in 0..3 {
        let id = closed_volume(&shelf).await;
        shelf.volume_delete(id).await.expect("deletes it");
    }
    fs::write(temp.path().join("trash/notes.txt"), "mine").expect("writes it");
    // What counts is when it was moved
    let old = std::time::SystemTime::now() - Duration::from_secs(1000);
    let file = fs::File::open(temp.path().join("trash/1.vol")).expect("opens it");
    file.set_modified(old).expect("changes it");
    assert_eq!((clean(Duration::from_secs(500)).await, trashed()), (0, 4));

    assert_eq!((clean(Duration::ZERO).await, trashed()), (2, 2));
    assert!(temp.path().join("trash/3.vol").exists());
    let id = closed_volume(&shelf).await;
    assert_eq!((id.get(), clean(Duration::ZERO).await), (4, 1));
    let error = shelf.volume_delete(VolumeId::new(3)).await.expect_err("is gone");
    assert!(matches!(error, Error::NoVolume { .. }), "{error}");
}

#[compio::test]
async fn test_a_volume_tells_whether_it_is_in_use_and_when_it_was_closed() {
    let temp = temp_dir();
    let before = now_ms();
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("creates it");
    let closed = closed_volume(&shelf).await;
    let open = shelf.volume_create().await.expect("creates one");
    let id = open.id();
    assert_eq!(shelf.volume_ids(), [closed, id]);
    let info = async |shelf: &Shelf, id| shelf.volume_info(id).await.expect("is there");
    let first = info(&shelf, closed).await;
    assert_eq!((first.closed, first.in_use, first.kind), (true, false, VolumeKind::Data));
    assert!((before..=now_ms()).contains(&first.closed_ms));
    let second = info(&shelf, id).await;
    assert_eq!((second.closed, second.in_use), (false, true));

    // As after a crash: nobody writes to it, and only its file knows when that ended
    drop((open, shelf));
    let shelf = Shelf::open(temp.path(), OPTIONS).await.expect("opens it");
    let second = info(&shelf, id).await;
    assert_eq!((second.closed, second.in_use, second.kind), (false, false, VolumeKind::Data));
    // The clock of a file system is a little behind
    assert!((before - 100..=now_ms()).contains(&second.closed_ms));
    let missing = shelf.volume_info(VolumeId::new(9)).await.expect_err("isn't there");
    assert!(matches!(missing, Error::NoVolume { .. }));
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
    let shelf = Shelf::open(&dir, ShelfOptions { uuid, ..OPTIONS }).await.expect("may become a shelf");
    fs::rename(&dir, &moved).expect("moves it");
    assert_eq!(uuid_create(&moved).await.expect("also while it is open"), uuid);
    assert_eq!(uuid_find(&moved).await.expect("reads it"), Some(uuid));
    drop(shelf);
    assert_ne!(uuid_create(&other).await.expect("creates it"), uuid);
}

#[compio::test]
async fn test_a_shelf_without_the_file_has_the_uuid_it_was_created_with() {
    let temp = temp_dir();
    drop(Shelf::open(temp.path(), OPTIONS).await.expect("creates it"));
    assert_eq!(uuid_find(temp.path()).await.expect("reads it"), Some(OPTIONS.uuid));
    assert_eq!(uuid_create(temp.path()).await.expect("reads it"), OPTIONS.uuid);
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
