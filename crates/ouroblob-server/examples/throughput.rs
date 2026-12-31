//! Measures how fast a node on this machine writes and reads: `cargo run --release -p
//! ouroblob-server --example throughput <directory> [sync]`. It leaves nothing in the directory,
//! whose disk is the one that is measured.

#![allow(clippy::disallowed_methods, reason = "it is no node")]

use std::path::Path;
use std::pin::pin;
use std::process::exit;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::future::select;
use futures_util::stream;
use grpc_compio::client::Endpoint;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;
use ouroblob_node::Reserve;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;

const SLOTS: usize = 4;
/// How long each stream writes.
const LASTS: Duration = Duration::from_secs(5);

#[compio::main]
async fn main() {
    let Some(parent) = std::env::args_os().nth(1) else {
        eprintln!("usage: throughput <directory> [sync]");
        exit(2);
    };
    // Whether each chunk is on disk before it is confirmed
    let sync = std::env::args_os().nth(2).is_some_and(|word| word == "sync");
    let dir = tempfile::tempdir_in(parent).expect("a temporary directory");
    std::fs::create_dir(dir.path().join("disk1")).expect("creates it");
    let ctl = Ctl::start(MemoryStore::new().connect(), options(dir.path())).await.expect("starts");
    assert!(ctl.problems().is_empty(), "{:?}", ctl.problems());
    let listen = ([127, 0, 0, 1], 0).into();
    let slots = SLOTS.try_into().expect("isn't zero");
    let mut server = Server::start(
        ServerOptions { listen, slots, internal_listen: None, sync, max_waiting: 64 << 20 },
        NodeId::new(1),
        Trust::default(),
    )
    .await
    .expect("starts");
    let address = format!("http://{}", server.address());
    let (done, all_done) = oneshot::channel::<()>();
    let clients = thread::spawn(move || {
        for (streams, len) in [(1, MAX_CHUNK), (16, MAX_CHUNK), (1, 4096), (16, 4096)] {
            measure(&address, streams, len);
        }
        for len in [4096, 64 << 10, 1 << 20] {
            measure_wait(&address, len);
        }
        drop(done);
    });
    select(pin!(server.run(&ctl)), all_done).await;
    clients.join().expect("doesn't panic");
    server.stop(&ctl).await.expect("stops");
}

fn options(dir: &Path) -> NodeOptions {
    NodeOptions {
        id: NodeId::new(1),
        zone: String::new(),
        data_address: String::new(),
        replica_address: String::new(),
        dir: dir.into(),
        allow_unmounted: true,
        reserve: Reserve::default(),
    }
}

/// Writes with that many streams, each on a thread and a connection of its own, and
/// reads what they have written.
fn measure(address: &str, streams: usize, len: usize) {
    let run = || {
        let address = address.to_owned();
        thread::spawn(move || Runtime::new().expect("a runtime").block_on(client(address, len)))
    };
    let clients: Vec<_> = (0..streams).map(|_| run()).collect();
    let (mut writes, mut reads) = (0.0, 0.0);
    for client in clients {
        let (write, read) = client.join().expect("doesn't panic");
        writes += write;
        reads += read;
    }
    let speed = |chunks: f64| chunks * len as f64 / 1e6;
    println!(
        "{streams:2} streams, chunks of {len:7}: wrote {:7.1} MB/s ({writes:6.0}/s), read {:7.1} MB/s ({reads:6.0}/s)",
        speed(writes),
        speed(reads),
    );
}

/// Writes with 8 streams at a steady rate that the disk can easily take, and tells how long
/// the chunks take until they are confirmed, counted from when they should be sent.
fn measure_wait(address: &str, len: usize) {
    let run = |_| {
        let address = address.to_owned();
        thread::spawn(move || Runtime::new().expect("a runtime").block_on(waits(address, len)))
    };
    let clients: Vec<_> = (0..8).map(run).collect();
    let mut waits: Vec<_> =
        clients.into_iter().flat_map(|client| client.join().expect("doesn't panic")).collect();
    waits.sort_unstable();
    let at = |part: f64| waits[((waits.len() - 1) as f64 * part) as usize].as_secs_f64() * 1e3;
    println!(
        "a chunk of {len:7} is confirmed after {:.2} ms, 99% after {:.2} ms, 99.9% after {:.2} ms, all after {:.2} ms",
        at(0.5),
        at(0.99),
        at(0.999),
        at(1.0),
    );
}

/// Writes 100 chunks in a second, long enough for several syncs in the background.
async fn waits(address: String, len: usize) -> Vec<Duration> {
    let endpoint = Endpoint::from_shared(address).expect("an address");
    let client = OuroblobClient::new(endpoint.connect().await.expect("connects"));
    let data = Bytes::from(vec![7; len]);
    let crc32c = crc32c::crc32c(&data);
    let chunk = WriteRequest {
        crc32c,
        data,
        owner: Bytes::from_static(b"owner"),
        sync: false,
        announced: 0,
        frees_space: false,
    };
    let (start, every) = (Instant::now(), Duration::from_millis(10));
    let chunks = stream::iter(0..2200).then(move |index| {
        let chunk = chunk.clone();
        async move {
            compio::time::sleep((start + every * index).saturating_duration_since(Instant::now())).await;
            chunk
        }
    });
    let mut acks = client.write(chunks).await.expect("starts it").into_inner().enumerate();
    let mut waits = Vec::new();
    while let Some((index, ack)) = acks.next().await {
        ack.expect("writes it");
        waits.push((start + every * index as u32).elapsed());
    }
    waits
}

/// Returns how many chunks it has written and read in a second.
async fn client(address: String, len: usize) -> (f64, f64) {
    let endpoint = Endpoint::from_shared(address).expect("an address");
    let client = OuroblobClient::new(endpoint.connect().await.expect("connects"));
    let data = Bytes::from(vec![7; len]);
    let crc32c = crc32c::crc32c(&data);
    let chunk = WriteRequest {
        crc32c,
        data,
        owner: Bytes::from_static(b"owner"),
        sync: false,
        announced: 0,
        frees_space: false,
    };
    let start = Instant::now();
    let chunks = stream::repeat(chunk).take_while(move |_| {
        let goes_on = start.elapsed() < LASTS;
        async move { goes_on }
    });
    let acks = client.write(chunks).await.expect("starts it").into_inner();
    let offsets: Vec<_> = acks.map(|ack| ack.expect("writes it").offset.expect("has one")).collect().await;
    let writes = offsets.len() as f64 / start.elapsed().as_secs_f64();

    let start = Instant::now();
    let reads = stream::iter(&offsets).take(20_000).map(|offset| read(&client, *offset, crc32c)).buffered(8);
    let count = reads.count().await;
    (writes, count as f64 / start.elapsed().as_secs_f64())
}

async fn read(client: &OuroblobClient<grpc_compio::client::Channel>, offset: Offset, crc32c: u32) {
    let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
    let mut pieces = client.read(request).await.expect("finds it").into_inner();
    while pieces.message().await.expect("reads it").is_some() {}
}
