//! Clients that write to a node while things go wrong. What has an ack must be there
//! whatever happens.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::cell::RefCell;
use std::future::ready;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use compio::time::timeout;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::machine;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::runner::Config;
use futures_channel::mpsc;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::StreamExt;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_integration::ServerProcess;
use ouroblob_integration::plug;
use ouroblob_integration::unplug;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfState;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_shelf::Directory;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_shelf::VolumeInfo;
use ouroblob_types::Disk::Ssd;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

type Client = OuroblobClient<Channel>;

const EIO: i32 = 5;
/// Enough for a node to notice that a disk is gone, or back.
const NOTICED: Duration = Duration::from_secs(45);

/// The chunks that have an ack.
#[derive(Clone, Default)]
struct Acked(Rc<RefCell<Vec<(Offset, Bytes)>>>);

impl Acked {
    fn count(&self) -> usize {
        self.0.borrow().len()
    }

    /// Writes random chunks in one stream until it ends.
    async fn write(&self, client: &Client, count: u64) -> Result<(), Status> {
        let chunks: Vec<_> = (0..count).map(|_| chunk()).collect();
        let mut acks = client.write(stream::iter(chunks.clone())).await?.into_inner();
        for chunk in chunks {
            let ack = acks.message().await?.expect("an ack for each chunk");
            self.0.borrow_mut().push((ack.offset.expect("every ack has one"), chunk.data));
        }
        assert_eq!(acks.message().await?, None);
        Ok(())
    }

    /// Reads all chunks.
    async fn check(&self, client: &Client) {
        let chunks = self.0.borrow().clone();
        for (offset, data) in chunks {
            let read = read(client, offset, &data).await;
            assert!(read.as_ref().is_ok_and(|read| *read == data), "{offset:?}: {read:?}");
        }
    }
}

fn chunk() -> WriteRequest {
    let data = Bytes::from(vec![below(256) as u8; below(100_000) as usize]);
    WriteRequest {
        crc32c: crc32c::crc32c(&data),
        data,
        owner: Bytes::from_static(b"owner"),
        sync: false,
        announced: 0,
        frees_space: false,
    }
}

async fn read(client: &Client, offset: Offset, data: &[u8]) -> Result<Bytes, Status> {
    let crc32c = crc32c::crc32c(data);
    let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
    let pieces: Vec<_> = client.read(request).await?.into_inner().collect().await;
    let pieces: Result<Vec<_>, _> = pieces.into_iter().map(|piece| Ok::<_, Status>(piece?.data)).collect();
    Ok(pieces?.concat().into())
}

#[compio_sim::test]
async fn test_what_has_an_ack_survives_a_power_cut() {
    let node = ServerProcess::spawn(MemoryStore::new(), 2);
    let acked = Acked::default();
    for _ in 0..3 {
        let client = node.client().await;
        acked.check(&client).await;
        let streams: Vec<_> = (0..4)
            .map(|_| {
                let (client, acked) = (client.clone(), acked.clone());
                compio::runtime::spawn(async move { while acked.write(&client, 20).await.is_ok() {} })
            })
            .collect();
        let before = acked.count();
        while acked.count() < before + 10 {
            sleep(Duration::from_micros(below(2000))).await;
        }
        node.cut_power();
        // Nobody tells the clients, and those of the last life must not go on in this one
        drop(streams);
    }
    acked.check(&node.client().await).await;
}

#[compio_sim::test]
async fn test_what_has_an_ack_survives_lost_connections() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let acked = Acked::default();
    let client = node.client().await;
    let streams = (0..4).map(|_| async {
        while acked.write(&client, 20).await.is_err() {
            sleep(Duration::from_millis(10)).await;
        }
    });
    let mut writing = pin!(join_all(streams));
    let mut resets = 0;
    // Both take random numbers. `timeout` would look at the two in an order that isn't the same each
    // time, and then each gets those of the other
    while let Either::Right(_) =
        select(writing.as_mut(), pin!(sleep(Duration::from_micros(below(5000))))).await
    {
        if resets < 5 {
            net::reset(Group::all(), Group::all());
            resets += 1;
        }
    }
    assert!(acked.count() >= 80);
    acked.check(&client).await;
}

#[compio_sim::test]
async fn test_a_disk_that_fails_ends_no_stream_if_there_is_another() {
    for kind in [DiskOp::Write, DiskOp::DataSync, DiskOp::Open] {
        let node = ServerProcess::spawn(MemoryStore::new(), 2);
        let client = node.client().await;
        let ctl = node.ctl().expect("it serves");
        // Those of the volumes, and not of what the node writes there itself
        let volumes = OpFilter::any().under("/ouroblob/disk1/volumes").kinds([kind]);
        // A volume is opened once, and written to all the time
        let nth = if kind == DiskOp::Open { 1 } else { 1 + below(4) };
        Disk::from_machine(node.machine()).fail_at(nth, EIO, volumes);
        let acked = Acked::default();
        // Each goes to a connection of its own, and so to any slot
        let clients = join_all((0..6).map(|_| node.client())).await;
        for ended in join_all(clients.iter().map(|client| acked.write(client, 20))).await {
            ended.expect("there is another disk");
        }
        assert!(ctl.shelves()[0].load().failing, "{kind:?}");
        // What was written there before can still be read
        acked.check(&client).await;
        machine::kill(node.machine());
    }
}

#[compio_sim::test]
async fn test_streams_end_when_no_disk_takes_data() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let client = node.client().await;
    let acked = Acked::default();
    acked.write(&client, 5).await.expect("the disk works");
    let volumes = OpFilter::any().under("/ouroblob/disk1/volumes").kinds([DiskOp::DataSync]);
    Disk::from_machine(node.machine()).fail_at(1 + below(3), EIO, volumes);
    for _ in 0..2 {
        let status = acked.write(&client, 100).await.expect_err("the disk fails");
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
    }
    acked.check(&client).await;
}

/// What users leave free is for chunks that take the place of others.
#[compio_sim::test]
async fn test_only_what_frees_space_is_written_to_a_disk_that_is_full() {
    const GIB: u64 = 1 << 30;
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let client = node.client().await;
    let shelf = node.ctl().expect("it serves").shelves().remove(0);
    shelf.set_free_bytes(10 * GIB);
    let frees = async || {
        let chunk = WriteRequest { frees_space: true, ..chunk() };
        let mut acks = client.write(stream::iter([chunk])).await?.into_inner();
        acks.message().await
    };
    let acked = Acked::default();
    for _ in 0..3 {
        let status = acked.write(&client, 1).await.expect_err("it is full");
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
        frees().await.expect("there is room for that").expect("an ack");
    }
    shelf.set_free_bytes(100 * GIB);
    acked.write(&client, 10).await.expect("there is room again");
    frees().await.expect("there is room").expect("an ack");
    shelf.set_free_bytes(GIB / 2);
    acked.check(&client).await;
}

#[compio_sim::test]
async fn test_streams_share_syncs() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let client = node.client().await;
    let disk = Disk::from_machine(node.machine());
    disk.set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(5)));
    let acked = Acked::default();
    for ended in join_all((0..50).map(|_| acked.write(&client, 20))).await {
        ended.expect("nothing fails");
    }
    assert_eq!(acked.count(), 1000);
    let syncs = disk.ops(&OpFilter::any().under("/ouroblob/disk1/volumes").kinds([DiskOp::DataSync]));
    // Whatever arrives during one shares the next
    assert!(syncs < 200, "{syncs} syncs");
}

#[compio_sim::test]
async fn test_a_disk_that_is_unplugged_is_used_again_when_it_is_back() {
    let node = ServerProcess::spawn(MemoryStore::new(), 2);
    let client = node.client().await;
    let (acked, stopped) = (Acked::default(), Cell::new(false));
    let disk = |shelf| format!("/ouroblob/disk{shelf}");
    let write = join_all((0..4).map(|_| async {
        while !stopped.get() {
            acked.write(&client, 3).await.expect("there is another disk");
            sleep(Duration::from_secs(5)).await;
        }
    }));
    let replug = async {
        sleep(Duration::from_secs(1)).await;
        for _ in 0..2 {
            let (first, data) = acked.0.borrow()[0].clone();
            let shelf = first.shelf;
            node.beside(async move { unplug(&disk(shelf), shelf.into()).await.expect("unplugs it") }).await;
            sleep(NOTICED).await;
            let status = read(&client, first, &data).await.expect_err("it is gone");
            assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
            assert_ne!(acked.0.borrow().last().expect("some").0.shelf, shelf);
            let plug = async move { plug(&disk(shelf), shelf.into(), Ssd).await.expect("plugs it in") };
            node.beside(plug).await;
            sleep(NOTICED * 2).await;
            read(&client, first, &data).await.expect("it is back");
        }
        stopped.set(true);
    };
    join(write, replug).await;
    acked.check(&client).await;
}

#[compio_sim::test]
async fn test_a_shelf_that_is_being_emptied_gets_nothing_new() {
    let store = MemoryStore::new();
    let node = ServerProcess::spawn(store.clone(), 2);
    let (acked, client) = (Acked::default(), node.client().await);
    acked.write(&client, 3).await.expect("works");
    let first = acked.0.borrow()[0].0.shelf;

    // Not even to the volume that is open
    let meta = store.connect();
    let uuid = Uuid::from_u128(first.into());
    meta.shelf_set_state(uuid, ShelfState::Active, ShelfState::Draining).await.expect("it is active");
    sleep(NOTICED).await;
    let before = acked.count();
    for _ in 0..5 {
        acked.write(&node.client().await, 3).await.expect("there is another disk");
    }
    assert!(acked.0.borrow()[before..].iter().all(|(offset, _)| offset.shelf != first));
    let shelf = node.ctl().expect("it serves").shelves().remove(first as usize - 1);
    let volumes = shelf.volume_list().await.expect("lists them");
    assert!(volumes.iter().all(|volume| volume.closed), "{volumes:?}");
    acked.check(&client).await;

    // And again once it may
    meta.shelf_set_state(uuid, ShelfState::Draining, ShelfState::Active).await.expect("it is draining");
    let other = Uuid::from_u128(3 - u128::from(first));
    meta.shelf_set_state(other, ShelfState::Active, ShelfState::Draining).await.expect("it is active");
    sleep(NOTICED).await;
    let before = acked.count();
    acked.write(&node.client().await, 3).await.expect("there is another disk");
    assert!(acked.0.borrow()[before..].iter().all(|(offset, _)| offset.shelf == first));
}

/// The volumes of a disk that no node uses.
async fn volumes(disk: u32) -> Vec<VolumeInfo> {
    let dir = format!("/ouroblob/disk{disk}");
    let found = Shelf::find(&Directory::open(&dir).await.expect("opens it"))
        .await
        .expect("reads it")
        .expect("it is there");
    let options = ShelfOptions { id: found.id, uuid: found.uuid, disk: found.disk, create: false };
    let shelf = Shelf::open(dir, options).await.expect("opens it");
    shelf.volume_list().await.expect("lists them")
}

#[compio_sim::test]
async fn test_a_clean_stop_finishes_what_was_received() {
    let store = MemoryStore::new();
    let node = ServerProcess::spawn(store.clone(), 2);
    let clients = join_all((0..4).map(|_| node.client())).await;
    let acked = Acked::default();
    let write = clients.iter().map(|client| async {
        loop {
            if let Err(status) = acked.write(client, 20).await {
                return status;
            }
        }
    });
    let stop = async {
        sleep(Duration::from_millis(1 + below(50))).await;
        let start = Instant::now();
        node.stop().await;
        assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
        // None was left as after a crash
        for volume in [node.beside(volumes(1)).await, node.beside(volumes(2)).await].concat() {
            assert!(volume.closed, "{volume:?}");
        }
    };
    let (ended, ()) = join(join_all(write), stop).await;
    for status in ended {
        assert_eq!(status.code(), Code::Unavailable, "{status}");
    }
    assert_eq!(store.node(NodeId::new(1)), None);
    node.cut_power();
    acked.check(&node.client().await).await;
}

const MINUTE: Duration = Duration::from_secs(60);

/// Runs a test that takes some hours, unlike others.
fn run_for_hours<W: Future<Output = ()>>(name: &str, test: impl Fn() -> W + Sync) {
    let limit = |builder: &mut compio_sim::Builder| {
        builder.time_limit(MINUTE * 300);
    };
    Config::from_env().configure(limit).run(name, test);
}

/// The volumes that a running node has.
async fn volumes_now(node: &ServerProcess) -> Vec<VolumeInfo> {
    let shelf = node.ctl().expect("it serves").shelves().remove(0);
    node.beside(async move { shelf.volume_list().await.expect("lists them") }).await
}

#[test]
fn test_a_volume_with_chunks_is_closed_after_an_hour_even_if_nobody_writes() {
    run_for_hours("test_a_volume_with_chunks_is_closed_after_an_hour_even_if_nobody_writes", closed_when_old);
}

async fn closed_when_old() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let client = node.client().await;
    let acked = Acked::default();
    acked.write(&client, 3).await.expect("nothing fails");
    sleep(MINUTE * 59).await;
    assert!(matches!(volumes_now(&node).await[..], [VolumeInfo { closed: false, .. }]));
    sleep(MINUTE * 3).await;
    assert!(matches!(volumes_now(&node).await[..], [VolumeInfo { closed: true, .. }]));

    // The next one gets no chunk, and so it isn't closed
    let wrong = WriteRequest { crc32c: 1, ..chunk() };
    let mut acks = client.write(stream::iter([wrong])).await.expect("starts it").into_inner();
    assert_eq!(acks.message().await.expect_err("it is wrong").code(), Code::InvalidArgument);
    sleep(MINUTE * 180).await;
    let volumes = volumes_now(&node).await;
    assert_eq!(volumes.iter().map(|volume| volume.closed).collect::<Vec<_>>(), [true, false]);
    acked.write(&client, 3).await.expect("nothing fails");
    acked.check(&client).await;
}

#[test]
fn test_closing_an_old_volume_disturbs_no_write() {
    run_for_hours("test_closing_an_old_volume_disturbs_no_write", write_while_old);
}

async fn write_while_old() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let client = node.client().await;
    // Each chunk takes 2 seconds, and so one is always being written
    Disk::from_machine(node.machine()).set_faults(DiskFaults::new().slow(1.0, Duration::from_secs(1)));
    let start = Instant::now();
    let data = Bytes::from_static(b"a chunk");
    let chunk = WriteRequest {
        crc32c: crc32c::crc32c(&data),
        data: data.clone(),
        owner: Bytes::new(),
        sync: false,
        announced: 0,
        frees_space: false,
    };
    let chunks = stream::repeat(chunk).then(async |chunk| {
        sleep(Duration::from_millis(1500)).await;
        chunk
    });
    // A call that runs may take 10 minutes more once its connection is about an hour old
    let chunks = chunks.take_while(move |_| ready(start.elapsed() < MINUTE * 63));
    let acks = client.write(chunks).await.expect("starts it").into_inner();
    let offsets: Vec<_> =
        acks.map(|ack| ack.expect("nothing fails").offset.expect("has one")).collect().await;
    let volumes: Vec<_> = offsets.chunk_by(|a, b| a.volume == b.volume).map(|part| part[0].volume).collect();
    assert_eq!(volumes, [1, 2]);
    let closed: Vec<_> = volumes_now(&node).await.iter().map(|volume| volume.closed).collect();
    assert_eq!(closed, [true, false]);
    // Around the time when it was closed, too
    let last = offsets.partition_point(|offset| offset.volume == 1);
    for offset in &offsets[last - 20..last + 20] {
        read(&client, *offset, &data).await.expect("the chunk is there");
    }
}

#[test]
fn test_no_call_fails_as_its_connection_gets_old() {
    run_for_hours("test_no_call_fails_as_its_connection_gets_old", call_while_old);
}

async fn call_while_old() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let clients = join_all((0..4).map(|_| node.client())).await;
    net::add_latency(Group::outside(), node.machine(), Duration::from_millis(below(50)));
    let data = Bytes::from_static(b"a chunk");
    // They aren't kept, as there are many
    let chunk =
        || WriteRequest { crc32c: crc32c::crc32c(&data), data: data.clone(), ..WriteRequest::default() };
    let write = async |client: &Client| {
        let mut acks = client.write(stream::iter([chunk()])).await.expect("nothing fails").into_inner();
        assert!(acks.message().await.expect("nothing fails").is_some());
        assert_eq!(acks.message().await.expect("nothing fails"), None);
    };
    join_all(clients.iter().map(write)).await;
    // The node ends each of them after 54 to 66 minutes
    sleep(MINUTE * 53).await;
    let start = Instant::now();
    let write_often = async |client: &Client| {
        while start.elapsed() < MINUTE * 14 {
            write(client).await;
            sleep(Duration::from_millis(below(500))).await;
        }
    };
    // More calls than one on each connection
    join_all(clients.iter().chain(&clients).map(write_often)).await;
}

#[compio_sim::test]
async fn test_nothing_more_is_confirmed_on_a_shelf_that_the_store_has_forgotten() {
    let store = MemoryStore::new();
    let node = ServerProcess::spawn(store.clone(), 1);
    let clients = join_all((0..4).map(|_| node.client())).await;
    // Slow enough that there are always chunks being written
    Disk::from_machine(node.machine()).set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(300)));
    let (acked, stopped) = (Acked::default(), Cell::new(false));
    let write = join_all(clients.iter().map(|client| async {
        while !stopped.get() {
            // It fails while there is no shelf
            _ = acked.write(client, 5).await;
            sleep(Duration::from_millis(below(2000))).await;
        }
    }));
    let forget = async {
        sleep(Duration::from_secs(5)).await;
        store.lose_data();
        // The node asks for the shelf before it claims it again, and lets go of it then
        while !node.ctl().expect("it serves").shelves().is_empty() {
            sleep(Duration::from_millis(1)).await;
        }
        // Until those that were on their way are there
        sleep(Duration::from_millis(100)).await;
        let before = acked.count();
        sleep(MINUTE / 2).await;
        assert_eq!(acked.count(), before);

        // Another disk gets the same id, and writes go on
        node.beside(async { plug("/ouroblob/disk2", 2, Ssd).await.expect("plugs it in") }).await;
        sleep(MINUTE).await;
        let shelves = node.ctl().expect("it serves").shelves();
        let found: Vec<_> =
            shelves.iter().map(|shelf| shelf.info()).map(|info| (info.id, info.uuid)).collect();
        assert_eq!(found, [(ShelfId::new(1), Uuid::from_u128(2))]);
        stopped.set(true);
        before
    };
    let (_, before) = join(write, forget).await;
    let chunks = acked.0.take();
    assert!(before > 0 && chunks.len() > before, "{before} and {}", chunks.len());
    for (index, (offset, data)) in chunks.into_iter().enumerate() {
        let read = read(&clients[0], offset, &data).await;
        if index < before {
            assert!(
                read.as_ref().is_err_and(|status| status.code() == Code::NotFound),
                "{offset:?}: {read:?}"
            );
        } else {
            assert!(read.as_ref().is_ok_and(|read| *read == data), "{offset:?}: {read:?}");
        }
    }
}

#[compio_sim::test]
async fn test_a_node_syncs_only_what_it_should() {
    for (of_node, of_chunk) in [(false, false), (false, true), (true, false)] {
        let node = ServerProcess::spawn_with(MemoryStore::new(), 1, of_node);
        let client = node.client().await;
        let count = || {
            let volumes = OpFilter::any().under("/ouroblob/disk1/volumes");
            Disk::from_machine(node.machine()).ops(&volumes.kinds([DiskOp::DataSync]))
        };
        let before = count();
        let chunk = WriteRequest { sync: of_chunk, ..chunk() };
        let mut acks = client.write(stream::iter([chunk])).await.expect("starts it").into_inner();
        acks.message().await.expect("writes it").expect("an ack");
        assert_eq!(count() > before, of_node || of_chunk);
        machine::kill(node.machine());
    }
}

#[compio_sim::test]
async fn test_a_process_that_crashes_loses_nothing_without_a_sync() {
    let node = ServerProcess::spawn_with(MemoryStore::new(), 2, false);
    let acked = Acked::default();
    for _ in 0..3 {
        acked.write(&node.client().await, 20).await.expect("nothing fails");
        node.kill();
        acked.check(&node.client().await).await;
    }
}

#[compio_sim::test]
async fn test_what_was_confirmed_is_on_disk_a_few_seconds_later() {
    let node = ServerProcess::spawn_with(MemoryStore::new(), 1, false);
    let acked = Acked::default();
    for _ in 0..3 {
        acked.write(&node.client().await, 20).await.expect("nothing fails");
        sleep(Duration::from_secs(6)).await;
        node.cut_power();
        acked.check(&node.client().await).await;
    }
}

#[compio_sim::test]
async fn test_a_volume_that_could_not_be_put_on_disk_takes_no_more() {
    let node = ServerProcess::spawn_with(MemoryStore::new(), 2, false);
    let client = node.client().await;
    let acked = Acked::default();
    acked.write(&client, 5).await.expect("nothing fails");
    let shelf = acked.0.borrow()[0].0.shelf;
    let volumes = format!("/ouroblob/disk{shelf}/volumes");
    let syncs = OpFilter::any().under(volumes).kinds([DiskOp::DataSync]);
    Disk::from_machine(node.machine()).fail_at(1, EIO, syncs);
    sleep(Duration::from_secs(6)).await;
    acked.write(&client, 5).await.expect("there is another disk");
    assert!(acked.0.borrow()[5..].iter().all(|(offset, _)| offset.shelf != shelf));
    let shelves = node.ctl().expect("it serves").shelves();
    let shelf = shelves.into_iter().find(|other| other.info().id.get() == shelf).expect("is there");
    assert!(shelf.load().failing);
    // The compactor can tell that something may be missing
    let volumes = node.beside(async move { shelf.volume_list().await.expect("lists them") }).await;
    assert!(volumes.iter().all(|volume| !volume.closed && !volume.in_use), "{volumes:?}");
}

#[compio_sim::test]
async fn test_room_that_a_client_does_not_use_comes_back() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    // All over one connection, so in one slot, which has less room than this
    let client = node.client().await;
    let announce = async || {
        let (sender, requests) = mpsc::unbounded();
        let announced = WriteRequest { announced: 8 << 20, ..WriteRequest::default() };
        sender.unbounded_send(announced).expect("it listens");
        (sender, client.write(requests).await.expect("starts it").into_inner())
    };
    // They get room as long as there is some, and never use it
    let mut hanging = Vec::new();
    let start = Instant::now();
    let mut last = loop {
        let mut client = announce().await;
        if timeout(Duration::from_secs(1), client.1.message()).await.is_err() {
            break client;
        }
        hanging.push(client);
    };
    assert!(hanging.len() > 1);
    while !last.1.message().await.expect("it is not refused").expect("an answer").go {}
    assert!(start.elapsed() < Duration::from_secs(25), "it took {:?}", start.elapsed());
    let status = hanging[0].1.message().await.expect_err("it had time enough");
    assert_eq!(status.code(), Code::Aborted);
}

#[compio_sim::test]
async fn test_small_chunks_that_are_announced_get_room_among_many_that_are_not() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    // All over one connection, so in one slot
    let client = node.client().await;
    Acked::default().write(&client, 1).await.expect("it works");
    let hangs = DiskFaults::new().slow(1.0, Duration::from_secs(60 * 60));
    Disk::from_machine(node.machine()).set_faults(hangs);
    let send = async |requests: Vec<WriteRequest>| {
        let requests = stream::iter(requests).chain(stream::pending());
        client.write(requests).await.expect("starts it").into_inner()
    };
    // Many more than the part of the memory for small ones
    let data = Bytes::from(vec![7; 64 << 10]);
    let tiny = WriteRequest { crc32c: crc32c::crc32c(&data), data, ..chunk() };
    let _streams = join_all((0..20).map(|_| send(vec![tiny.clone(); 8]))).await;
    sleep(Duration::from_secs(1)).await;
    let mut acks = send(vec![WriteRequest { announced: 200_000, ..WriteRequest::default() }]).await;
    let answer = timeout(Duration::from_secs(1), acks.message()).await.expect("it needn't wait");
    assert!(answer.expect("it works").expect("an answer").go);
    // Whoever sends more than it has announced is wrong
    let requests = vec![WriteRequest { announced: 100, ..WriteRequest::default() }, tiny];
    let mut acks = send(requests).await;
    assert!(acks.message().await.expect("it works").expect("an answer").go);
    assert_eq!(acks.message().await.expect_err("it is larger").code(), Code::InvalidArgument);
}
