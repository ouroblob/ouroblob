//! Loses power, or fails, at every disk operation of opening a shelf, creating
//! volumes and deleting some. Afterwards the shelf must open, still have
//! everything that was returned, and not use an id again.
#![cfg(compio_sim)]

use std::collections::BTreeSet;
use std::time::Duration;

use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::OpFilter;
use ouroblob_shelf::Directory;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

const OPTIONS: ShelfOptions = ShelfOptions {
    id: ShelfId::new(1),
    uuid: Uuid::from_u128(7),
    disk: ouroblob_types::Disk::Ssd,
    create: true,
};
const EIO: i32 = 5;

#[derive(Default)]
struct Seen {
    volumes: BTreeSet<u64>,
    /// The one whose deletion was started, and didn't return.
    deleting: Option<u64>,
    deleted: BTreeSet<u64>,
    /// Whether the trash may have lost all but its highest one.
    cleaned: bool,
}

async fn work(dir: &str, seen: &mut Seen) -> Result<(), Error> {
    let shelf = Shelf::open(dir, OPTIONS).await?;
    // Deletes the highest one, too: its id must stay taken
    for delete in [false, true, false, true] {
        let volume = shelf.volume_create().await?;
        let id = volume.id();
        seen.volumes.insert(id.get());
        if delete {
            volume.close().await?;
            seen.volumes.remove(&id.get());
            seen.deleting = Some(id.get());
            shelf.volume_delete(id).await?;
            seen.deleting = None;
            seen.deleted.insert(id.get());
        }
    }
    seen.cleaned = true;
    shelf.trash_clean(Duration::ZERO).await?;
    Ok(())
}

/// Counts the operations of [`work`].
async fn count_operations() -> u64 {
    let disk = Disk::current();
    let before = disk.ops(&OpFilter::any());
    work("/counted", &mut Seen::default()).await.expect("nothing fails");
    let ops = disk.ops(&OpFilter::any()) - before;
    assert!(ops > 40, "only {ops} operations");
    ops
}

/// The numbers of the volume files in `sub`, which must be the only files.
async fn numbers(dir: &str, sub: &str) -> BTreeSet<u64> {
    let mut numbers = BTreeSet::new();
    for entry in compio::fs::read_dir(format!("{dir}/{sub}")).await.expect("lists it") {
        let name = entry.file_name().into_string().expect("is text");
        let number = name.strip_suffix(".vol").and_then(|name| name.parse().ok());
        numbers.insert(number.unwrap_or_else(|| panic!("{dir}/{sub}/{name} is left over")));
        let content = compio::fs::read(entry.path()).await.expect("reads it");
        assert!(content.len() >= 4096, "{dir}/{sub}/{name} is whole");
        assert_ne!(content[4092..4096], [0; 4], "{dir}/{sub}/{name} is whole");
    }
    numbers
}

/// Checks a shelf after `work` was cut off, and finishes the deletion.
async fn check(dir: &str, shelf: &Shelf, seen: &Seen) {
    let volumes = numbers(dir, "volumes").await;
    let trash = numbers(dir, "trash").await;
    assert_eq!(shelf.stats().await.expect("has some").volumes, volumes.len() as u64);
    assert!(volumes.is_superset(&seen.volumes), "{dir}: {:?} are gone", seen.volumes);
    let kept: BTreeSet<_> = match seen.cleaned {
        true => seen.deleted.last().copied().into_iter().collect(),
        false => seen.deleted.clone(),
    };
    assert!(trash.is_superset(&kept), "{dir}: {kept:?} are not in the trash");
    assert!(volumes.is_disjoint(&seen.deleted), "{dir}: one of {:?} is back", seen.deleted);

    if let Some(number) = seen.deleting {
        assert!(volumes.contains(&number) || trash.contains(&number), "{dir}: volume {number} is lost");
        shelf.volume_delete(VolumeId::new(number)).await.expect("deletes it again");
        assert!(!numbers(dir, "volumes").await.contains(&number), "{dir}: volume {number} stays");
        assert!(numbers(dir, "trash").await.contains(&number), "{dir}: volume {number} is lost");
    }

    let next = shelf.volume_create().await.expect("creates one").id().get();
    let used = volumes.union(&trash).chain(&seen.volumes).chain(&seen.deleted).chain(&seen.deleting);
    assert!(used.into_iter().all(|number| *number < next), "{dir}: volume {next} is used again");
}

#[compio_sim::test]
async fn test_a_power_cut_loses_nothing_that_was_returned() {
    let disk = Disk::current();
    let ops = count_operations().await;
    for n in 1..=ops {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let dir = format!("/shelf-{n}-{point:?}");
            let mut seen = Seen::default();
            disk.crash_at(n, point, OpFilter::any());
            let result = work(&dir, &mut seen).await;
            assert!(disk.is_crashed(), "operation {n} of {ops} was not reached: {result:?}");
            disk.restart();

            let shelf = Shelf::open(&dir, OPTIONS).await.expect("the shelf opens after a power cut");
            check(&dir, &shelf, &seen).await;
        }
    }
}

/// The process ends at any operation, the next one opens the shelf, and only
/// then the power is cut: what the second one found must stay, though the
/// first one may not have synced it.
#[compio_sim::test]
async fn test_what_an_open_finds_after_a_failure_survives_a_power_cut() {
    let disk = Disk::current();
    let ops = count_operations().await;
    for n in 1..=ops {
        let dir = format!("/shelf-{n}");
        let mut seen = Seen::default();
        disk.fail_at(n, EIO, OpFilter::any());
        assert!(work(&dir, &mut seen).await.is_err(), "{dir}: the failure is not reported");

        drop(Shelf::open(&dir, OPTIONS).await.expect("the shelf opens after a failure"));
        let found = (numbers(&dir, "volumes").await, numbers(&dir, "trash").await);
        disk.power_loss();
        disk.restart();

        // It may not be created again: it was there
        let options = ShelfOptions { create: false, ..OPTIONS };
        let shelf = Shelf::open(&dir, options).await.expect("the shelf is still there");
        assert_eq!((numbers(&dir, "volumes").await, numbers(&dir, "trash").await), found, "{dir}");
        check(&dir, &shelf, &seen).await;
    }
}

async fn uuid_find(dir: &str) -> Result<Option<Uuid>, Error> {
    Shelf::uuid_find(&Directory::open(dir).await?).await
}

async fn uuid_create(dir: &str) -> Result<Uuid, Error> {
    Shelf::uuid_create(&Directory::open(dir).await?).await
}

/// Whatever was seen of the UUID of a directory must stay.
#[compio_sim::test]
async fn test_a_power_cut_leaves_no_wrong_uuid() {
    let disk = Disk::current();
    for n in 1.. {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let dir = format!("/{n}-{point:?}");
            compio::fs::create_dir(&dir).await.expect("creates it");
            disk.crash_at(n, point, OpFilter::any());
            let created = uuid_create(&dir).await;
            if !disk.is_crashed() {
                disk.stop_failing();
                assert!(n > 8, "only {n} operations");
                return;
            }
            disk.restart();
            // Its name may not be durable yet
            compio::fs::create_dir_all(&dir).await.expect("creates it");
            let found = uuid_find(&dir).await.expect("is not damaged");
            assert!(created.is_err() || found == created.ok(), "{dir}: the UUID is lost");
            let uuid = uuid_create(&dir).await.expect("finishes it");
            assert!(found.is_none_or(|found| found == uuid));
            disk.power_loss();
            assert_eq!(uuid_find(&dir).await.expect("reads it"), Some(uuid), "{dir}");
        }
    }
}
