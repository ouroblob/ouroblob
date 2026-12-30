//! Tasks that write to one volume at the same time while the disk is slow,
//! writes are cancelled, and at some point an operation fails. What was written
//! before stays readable, and nothing more is written after.
#![cfg(compio_sim)]

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::rand::below;
use futures_util::future;
use futures_util::future::Either;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

const OPTIONS: ShelfOptions = ShelfOptions {
    id: ShelfId::new(1),
    uuid: Uuid::from_u128(7),
    disk: ouroblob_types::Disk::Ssd,
    create: true,
};
const EIO: i32 = 5;
/// The writes of a task that must be enough to meet the error.
const MAX_WRITES: usize = 100;

type Chunks = Rc<RefCell<Vec<(Offset, Bytes)>>>;

/// Writes until an error, gives up on some of the writes, and syncs at times.
async fn write_and_give_up(volume: Rc<Volume>, chunks: Chunks) -> Error {
    for _ in 0..MAX_WRITES {
        let data: Bytes = (0..below(100_000)).map(|_| below(256) as u8).collect();
        let write = volume.write(Bytes::from_static(b"owner"), data.clone(), crc32c::crc32c(&data));
        // The timeout of compio picks at random which of the two it looks at first
        let write = std::pin::pin!(write);
        let sleep = std::pin::pin!(compio::time::sleep(Duration::from_micros(below(2000))));
        match future::select(write, sleep).await {
            Either::Left((Ok(offset), _)) => chunks.borrow_mut().push((offset, data)),
            Either::Left((Err(error), _)) => return error,
            Either::Right(_) => {}
        }
        if below(4) == 0
            && let Err(error) = volume.sync().await
        {
            return error;
        }
    }
    panic!("no error after {MAX_WRITES} writes");
}

#[compio_sim::test]
async fn test_a_volume_stops_at_the_first_error() {
    let disk = Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    for kind in [DiskOp::Write, DiskOp::DataSync] {
        disk.set_faults(DiskFaults::new().cancelled_write_lands(0.5).slow(0.5, Duration::from_micros(500)));
        let volume = Rc::new(shelf.volume_create().await.expect("creates it"));
        let filter = OpFilter::any().kinds([kind]);
        disk.fail_at(5 + below(10), EIO, filter);
        let chunks = Chunks::default();
        let tasks: Vec<_> = (0..4)
            .map(|_| compio::runtime::spawn(write_and_give_up(volume.clone(), chunks.clone())))
            .collect();
        for task in tasks {
            let error = task.await.expect("doesn't panic");
            assert!(matches!(error, Error::Io { .. } | Error::NotWritable { .. }), "{error}");
        }

        let writes = disk.ops(&OpFilter::any().kinds([DiskOp::Write, DiskOp::DataSync]));
        let error = volume.write(Bytes::new(), Bytes::new(), 0).await.expect_err("it has stopped");
        assert!(matches!(error, Error::NotWritable { .. }), "{error}");
        for (offset, data) in chunks.take() {
            assert_eq!(volume.read(offset).await.expect("reads it"), data);
        }
        let volume = Rc::into_inner(volume).expect("no task has it any more");
        assert!(matches!(volume.close().await, Err(Error::NotWritable { .. })));
        assert_eq!(disk.ops(&OpFilter::any().kinds([DiskOp::Write, DiskOp::DataSync])), writes);
    }
}
