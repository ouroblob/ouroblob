use std::pin::pin;
use std::time::Duration;
use std::time::SystemTime;

use bytes::Bytes;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use futures_util::future::join_all;

use super::*;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
const EIO: i32 = 5;
const ENOSPC: i32 = 28;

/// All that is done to a volume that is written to.
async fn work(shelf: &Shelf) -> Result<(), Error> {
    let volume = shelf.volume_create().await?;
    let data = Bytes::from_static(b"meow");
    volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await?;
    volume.sync().await?;
    volume.close().await
}

#[compio_sim::test]
async fn test_a_shelf_is_failing_or_full_after_any_error_of_its_disk() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/counted", OPTIONS).await.expect("creates it");
    let before = disk.ops(&OpFilter::any());
    work(&shelf).await.expect("nothing fails");
    let ops = disk.ops(&OpFilter::any()) - before;
    assert!(ops > 10, "only {ops} operations");
    assert!(!shelf.load().failing && !shelf.load().full);

    for n in 1..=ops {
        for (code, failing) in [(EIO, true), (ENOSPC, false)] {
            let shelf = Shelf::open(format!("/shelf-{n}-{code}"), OPTIONS).await.expect("creates it");
            disk.fail_at(n, code, OpFilter::any());
            let error = work(&shelf.clone()).await.expect_err("an operation failed");
            assert_eq!(
                (shelf.load().failing, shelf.load().full),
                (failing, !failing),
                "operation {n}: {error}"
            );
            // It is up to the others to stop using it
            shelf.volume_create().await.expect("works again");
            assert_eq!(shelf.load().failing, failing);
        }
    }
}

#[compio_sim::test]
async fn test_a_simulated_disk_has_the_space_that_the_test_says() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    assert_eq!(shelf.load().free_bytes, 1 << 40);
    shelf.clone().set_free_bytes(7);
    assert_eq!(shelf.load().free_bytes, 7);
    let stats = shelf.stats().await.expect("has some");
    assert_eq!((stats.free_bytes, stats.total_bytes), (7, 1 << 40));
}

#[compio_sim::test]
async fn test_stats_wait_for_a_disk_that_hangs() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    let writes = OpFilter::any().kinds([DiskOp::Open, DiskOp::Write, DiskOp::Sync]);
    compio_sim::fs::Disk::current().pause_at(1, Duration::from_secs(100), writes);
    let mut stats = pin!(shelf.stats());
    assert!(compio::time::timeout(Duration::from_secs(99), stats.as_mut()).await.is_err());
    stats.await.expect("the disk answers again");
    assert!(!shelf.load().failing);
}

#[compio_sim::test]
async fn test_stats_find_out_that_the_disk_fails() {
    let disk = compio_sim::fs::Disk::current();
    for kind in [DiskOp::Open, DiskOp::Write, DiskOp::Sync, DiskOp::Unlink] {
        let shelf = Shelf::open(format!("/{kind:?}"), OPTIONS).await.expect("creates it");
        disk.fail_at(1, EIO, OpFilter::any().kinds([kind]));
        let error = shelf.stats().await.expect_err("the disk fails");
        assert!(matches!(error, Error::Io { .. }), "{error}");
        assert!(shelf.load().failing, "{kind:?}");
        shelf.stats().await.expect("works again");
        assert!(shelf.load().failing, "{kind:?}");
    }
}

#[compio_sim::test]
async fn test_a_shelf_is_full_until_stats_find_room() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    disk.set_capacity(disk.usage());
    assert!(shelf.volume_create().await.is_err(), "there is no room");
    for _ in 0..2 {
        shelf.stats().await.expect("the disk works");
        assert!(shelf.load().full && !shelf.load().failing);
    }
    disk.set_capacity(None);
    shelf.stats().await.expect("the disk works");
    assert!(!shelf.load().full && !shelf.load().failing);
}

/// Each time, the file must be a new one: an old one says nothing about the room
/// for another.
#[compio_sim::test]
async fn test_stats_leave_no_file_behind() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    let names = async || {
        let entries = compio::fs::read_dir("/shelf").await.expect("lists it");
        entries.map(|entry| entry.file_name()).collect::<Vec<_>>()
    };
    let before = names().await;
    for (n, kind) in [(1, DiskOp::Write), (1, DiskOp::Sync), (100, DiskOp::Sync)] {
        disk.fail_at(n, ENOSPC, OpFilter::any().kinds([kind]));
        shelf.stats().await.expect("the disk works");
        assert_eq!(shelf.load().full, n == 1);
        assert_eq!(names().await, before);
    }
}

#[compio_sim::test]
async fn test_clones_may_ask_for_stats_at_once() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    disk.set_faults(DiskFaults::new().slow(0.5, Duration::from_millis(1)));
    for _ in 0..20 {
        for result in join_all((0..4).map(|_| shelf.stats())).await {
            result.expect("has some");
        }
    }
    assert!(!shelf.load().failing && !shelf.load().full);
}

#[compio_sim::test]
async fn test_a_shelf_opens_after_a_power_cut_during_stats() {
    let disk = compio_sim::fs::Disk::current();
    for n in 1.. {
        let dir = format!("/shelf-{n}");
        let shelf = Shelf::open(&dir, OPTIONS).await.expect("creates it");
        disk.crash_at(n, CrashPoint::After, OpFilter::any());
        let _ = shelf.stats().await;
        if !disk.is_crashed() {
            disk.stop_failing();
            assert!(n > 4, "only {n} operations");
            break;
        }
        disk.restart();
        let shelf = Shelf::open(&dir, ShelfOptions { create: false, ..OPTIONS }).await.expect("opens it");
        shelf.stats().await.expect("has some");
    }
}

#[compio_sim::test]
async fn test_a_disk_that_fails_while_it_is_full_is_failing() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    let disk = compio_sim::fs::Disk::current();
    // There is no room to write the probe, and then it can't be removed
    let probe = OpFilter::any().under("/shelf/probe");
    disk.fail_at(2, ENOSPC, probe.clone());
    disk.fail_at(3, EIO, probe);
    let result = shelf.stats().await;
    assert!(matches!(result, Err(Error::Io { .. })), "{result:?}");
    assert!(shelf.load().full && shelf.load().failing);
}

#[compio_sim::test]
async fn test_a_trash_with_nothing_to_remove_is_not_synced() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    for count in [0, 1] {
        let volume = shelf.volume_create().await.expect("creates one");
        let id = volume.id();
        volume.close().await.expect("closes it");
        shelf.volume_delete(id).await.expect("deletes it");
        assert_eq!(shelf.trash_clean(Duration::ZERO).await.expect("cleans it"), count);
        // Only the one with the highest number is left
        let syncs = OpFilter::any().kinds([DiskOp::Sync]);
        let before = compio_sim::fs::Disk::current().ops(&syncs);
        assert_eq!(shelf.trash_clean(Duration::ZERO).await.expect("cleans it"), 0);
        assert_eq!(compio_sim::fs::Disk::current().ops(&syncs), before);
    }
}

#[compio_sim::test]
async fn test_a_volume_whose_data_may_be_lost_gets_no_end() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    for kind in [DiskOp::Write, DiskOp::DataSync] {
        let volume = shelf.volume_create().await.expect("creates it");
        let id = volume.id();
        volume.write(Bytes::new(), Bytes::new(), 0).await.expect("the system takes it");
        // What the system couldn't write in the meantime only shows now
        let volumes = OpFilter::any().under("/shelf/volumes").kinds([kind]);
        compio_sim::fs::Disk::current().fail_at(1, EIO, volumes);
        assert!(shelf.volume_info(id).await.expect("is there").in_use);
        let _ = volume.close().await.expect_err("the disk fails");
        let info = shelf.volume_info(id).await.expect("is there");
        // Others can look at it, and see that something may be missing
        assert_eq!((info.closed, info.in_use), (false, false));
        shelf.volume_delete(id).await.expect("nobody writes to it");
    }
}

#[compio_sim::test]
async fn test_what_a_crashed_process_has_left_is_on_disk_once_the_shelf_is_open() {
    let disk = compio_sim::fs::Disk::current();
    for fails in [false, true] {
        let dir = format!("/shelf-{fails}");
        let shelf = Shelf::open(&dir, OPTIONS).await.expect("creates it");
        let volume = shelf.volume_create().await.expect("creates it");
        let data = Bytes::from_static(b"meow");
        let written = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await;
        let offset = written.expect("the system takes it");
        drop((volume, shelf));

        if fails {
            let volumes = OpFilter::any().under(format!("{dir}/volumes/1.vol")).kinds([DiskOp::DataSync]);
            disk.fail_at(1, EIO, volumes);
        }
        let shelf = Shelf::open(&dir, OPTIONS).await.expect("opens it");
        assert_eq!(shelf.load().failing, fails);
        let volume = shelf.volume_open(offset.volume).await.expect("is there");
        assert_eq!(volume.read(offset).await.expect("reads it"), data);
        if !fails {
            drop((volume, shelf));
            disk.power_loss();
            let shelf = Shelf::open(&dir, OPTIONS).await.expect("opens it");
            let volume = shelf.volume_open(offset.volume).await.expect("is there");
            assert_eq!(volume.read(offset).await.expect("reads it"), data);
        }
    }
}

#[compio_sim::test]
async fn test_what_was_deleted_while_the_clock_was_ahead_goes_away_as_well() {
    const MINUTE: Duration = Duration::from_secs(60);
    let machine = compio_sim::machine::add("late", compio_sim::machine::add_datacenter());
    let (done, is_done) = futures_channel::oneshot::channel();
    let done = std::cell::RefCell::new(Some(done));
    let main = move || {
        let done = done.take();
        async move {
            let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
            // Files have times close to 1970 here. Seen from some time before that, their clock was ahead
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).expect("it is later");
            let behind = i64::try_from((now + 48 * MINUTE).as_nanos()).expect("it fits");
            compio_sim::time::set_clock_skew(machine, -behind);
            for _ in 0..3 {
                let volume = shelf.volume_create().await.expect("creates one");
                let id = volume.id();
                volume.close().await.expect("closes it");
                shelf.volume_delete(id).await.expect("deletes it");
            }
            let clean = async || shelf.trash_clean(24 * MINUTE).await.expect("cleans it");
            assert_eq!(clean().await, 0);
            compio::time::sleep(23 * MINUTE).await;
            assert_eq!(clean().await, 0);
            compio::time::sleep(2 * MINUTE).await;
            assert_eq!(clean().await, 2, "the highest number stays");
            done.expect("it runs once").send(()).expect("somebody waits");
        }
    };
    compio_sim::process::Builder::new("node").machine(machine).spawn(main);
    is_done.await.expect("all is right");
}

#[compio_sim::test]
async fn test_a_delete_goes_on_if_nobody_waits_for_it() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    for _ in 0..2 {
        shelf.volume_create().await.expect("creates one").close().await.expect("closes it");
    }
    let id = VolumeId::new(1);
    disk.pause_at(1, Duration::from_secs(100), OpFilter::any().kinds([DiskOp::Rename]));
    let delete = compio::time::timeout(Duration::from_secs(60), shelf.volume_delete(id));
    assert!(delete.await.is_err(), "the disk hangs");
    compio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(shelf.volume_ids(), [VolumeId::new(2)]);
    assert_eq!(shelf.trash_clean(Duration::ZERO).await.expect("cleans it"), 1);
    assert!(compio::fs::metadata("/shelf/trash/1.vol").await.is_err(), "its space is free");
}

#[compio_sim::test]
async fn test_a_disk_that_deletes_nothing_is_failing() {
    let disk = compio_sim::fs::Disk::current();
    for kind in [DiskOp::Rename, DiskOp::Unlink] {
        let shelf = Shelf::open(format!("/{kind:?}"), OPTIONS).await.expect("creates it");
        for _ in 0..2 {
            shelf.volume_create().await.expect("creates one").close().await.expect("closes it");
        }
        let delete = async || {
            shelf.volume_delete(VolumeId::new(1)).await?;
            shelf.trash_clean(Duration::ZERO).await
        };
        disk.fail_at(1, EIO, OpFilter::any().kinds([kind]));
        _ = delete().await.expect_err("an operation failed");
        assert!(shelf.load().failing, "{kind:?}");
        delete().await.expect("works again");
    }
}
