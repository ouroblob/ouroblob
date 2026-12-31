//! Measures how fast objects are written to three nodes on this machine, and read:
//! `cargo bench -p ouroblob-cli`. It needs Docker, for an Oxia server.

#![allow(clippy::disallowed_methods, reason = "a benchmark may block its thread")]

#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../tests/objects/cluster.rs"]
mod cluster;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../tests/program/process.rs"]
mod process;

use std::cell::Cell;
use std::num::NonZeroU32;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::runtime::Runtime;
use futures_util::future::join_all;
use ouroblob::objects::Error;
use ouroblob::objects::OxiaClient;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Meta;

use crate::cluster::Cluster;

/// The size of the large object.
const LARGE: u64 = 1 << 30;
/// How much of it the writer gets at once.
const PIECE: usize = 1 << 20;
/// How long small objects are measured.
const RUN: Duration = Duration::from_secs(5);

fn main() {
    let runtime = Runtime::new().expect("starts");
    runtime.block_on(async {
        let Some(cluster) = Cluster::start(3, false).await else { return };
        for replicas in [1, 3] {
            let config = NonZeroU32::new(replicas).expect("not zero");
            cluster.meta.config_set(BUCKET_REPLICAS, config).await.expect("Oxia works");
            let client = cluster.client().await;
            let bucket = format!("bucket{replicas}");
            client.bucket_create(&bucket).await.expect("creates it");
            large(&client, &bucket, replicas).await.expect("the nodes work");
            for tasks in [1, 64] {
                small(&client, &bucket, replicas, tasks).await;
            }
        }
    });
}

async fn large(client: &OxiaClient, bucket: &str, replicas: u32) -> Result<(), Error> {
    let piece = Bytes::from(vec![7; PIECE]);
    let start = Instant::now();
    let mut writer = client.object_writer(bucket, "large", WriterOptions::default()).await?;
    for _ in 0..LARGE / PIECE as u64 {
        writer.write(piece.clone()).await?;
    }
    writer.close("etag", None).await?;
    let written = speed(start);

    let start = Instant::now();
    assert_eq!(read(client, bucket, "large").await?, LARGE);
    println!(
        "{replicas} replicas, 1 GiB: written with {written:.0} MB/s, read with {:.0} MB/s",
        speed(start)
    );
    Ok(())
}

fn speed(start: Instant) -> f64 {
    LARGE as f64 / start.elapsed().as_secs_f64() / 1e6
}

/// Reads an object, and returns how many bytes it has.
async fn read(client: &OxiaClient, bucket: &str, name: &str) -> Result<u64, Error> {
    let mut reader = client.object_reader(bucket, name, ReaderOptions::default()).await?;
    let mut size = 0;
    while let Some(piece) = reader.read().await? {
        size += piece.len() as u64;
    }
    Ok(size)
}

/// Writes and reads objects of 4 KiB, so many at once.
async fn small(client: &OxiaClient, bucket: &str, replicas: u32, tasks: usize) {
    let data = Bytes::from(vec![7; 4096]);
    let written = count(tasks, async |number| {
        let name = format!("small{tasks}/{number}");
        let mut writer = client.object_writer(bucket, &name, WriterOptions::default()).await?;
        writer.write(data.clone()).await?;
        writer.close("etag", None).await?;
        Ok(())
    })
    .await;
    let read = count(tasks, async |number| {
        assert_eq!(read(client, bucket, &format!("small{tasks}/{}", number % written)).await?, 4096);
        Ok(())
    })
    .await;
    let per_second = |count: u64| count / RUN.as_secs();
    println!(
        "{replicas} replicas, 4 KiB, {tasks} at once: {} written and {} read in a second",
        per_second(written),
        per_second(read)
    );
}

/// Does something with the numbers from 0 on for a while, in so many tasks. Returns how
/// many it has done.
async fn count(tasks: usize, work: impl AsyncFn(u64) -> Result<(), Error>) -> u64 {
    let (start, next) = (Instant::now(), Cell::new(0));
    let task = async || {
        while start.elapsed() < RUN {
            work(next.replace(next.get() + 1)).await.expect("the nodes work");
        }
    };
    join_all((0..tasks).map(|_| task())).await;
    next.get()
}
