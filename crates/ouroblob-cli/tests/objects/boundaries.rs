use std::ops::Range;

use bytes::Bytes;
use ouroblob::objects::ByteRange;
use ouroblob::objects::OxiaClient;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use rustix::process::Signal;

use crate::cluster::Cluster;
use crate::stored::BUCKET;
use crate::stored::CHUNK;
use crate::stored::data;
use crate::stored::pieces;
use crate::stored::read_all;
use crate::stored::write;

/// Up to this size, a request is a small one.
const SMALL: usize = 64 << 10;
/// How much a reader asks a node for at least.
const PIECE: usize = 1 << 20;
const SIZES: [usize; 13] = [
    SMALL - 1,
    SMALL,
    SMALL + 1,
    PIECE - 1,
    PIECE,
    PIECE + 1,
    CHUNK - 1,
    CHUNK,
    CHUNK + 1,
    CHUNK + SMALL - 1,
    CHUNK + SMALL,
    CHUNK + SMALL + 1,
    2 * CHUNK + PIECE + 5,
];
/// Of an upload in parts.
const PARTS: [usize; 7] = [SMALL, 1, CHUNK + SMALL, SMALL - 1, CHUNK, 2 * CHUNK + 1, SMALL + 1];

/// Reads ranges that begin and end next to all the places where something changes, and others.
/// Returns how many.
async fn check(client: &OxiaClient, name: &str, whole: &Bytes, places: &[usize]) -> usize {
    let size = whole.len();
    let mut near: Vec<_> =
        places.iter().flat_map(|place| [place.wrapping_sub(1), *place, place + 1]).collect();
    near.retain(|place| *place <= size);
    let mut ranges: Vec<Range<usize>> = std::iter::once(0..size).collect();
    for start in &near {
        ranges.push(*start..size.min(start + 1));
        ranges.push(*start..size.min(start + SMALL));
        ranges.push(start.saturating_sub(SMALL)..*start);
        let end = near[fastrand::usize(..near.len())];
        ranges.push(*start.min(&end)..*start.max(&end));
        let any = fastrand::usize(..size);
        ranges.push(any..size.min(any + 1 + fastrand::usize(..2 * CHUNK)));
    }
    ranges.retain(|range| !range.is_empty());
    for range in &ranges {
        let options = ReaderOptions { range: Some(ByteRange::Within(range.start as u64..range.end as u64)) };
        let reader = client.object_reader(BUCKET, name, options).await.expect("it is there");
        let found = read_all(reader).await.unwrap_or_else(|error| panic!("{name}, {range:?}: {error:?}"));
        assert!(found == whole[range.clone()], "{name}, {range:?}");
    }
    ranges.len()
}

/// Also while a node is gone, and while one is killed.
#[compio::test]
#[ignore = "it takes long, and no other test may use the same Oxia"]
async fn test_ranges_next_to_all_boundaries() {
    let Some(mut cluster) = Cluster::start(3, false).await else { return };
    let client = cluster.client().await;
    client.bucket_create(BUCKET).await.expect("creates it");
    for size in SIZES {
        write(&client, size).await.expect("stores it");
    }
    let upload = client.upload_create(BUCKET, "parts", UploadOptions::default()).await.expect("starts");
    let (mut parts, mut whole, mut of_parts) = (Vec::new(), Vec::new(), vec![0]);
    for (number, size) in (1..).zip(PARTS) {
        let mut writer = client.upload_writer(&upload, number).await.expect("starts");
        for piece in pieces(data(size)) {
            writer.write(piece).await.expect("stores it");
        }
        parts.push((number, writer.close(format!("etag{number}"), None).await.expect("stores it").etag));
        let start = whole.len();
        of_parts.extend([start + size.min(PIECE), start + size.min(CHUNK), start + size]);
        whole.extend_from_slice(&data(size));
    }
    client.upload_complete(&upload, &parts, "all", None, None).await.expect("completes it");
    client.until_copied().await;
    let whole = Bytes::from(whole);

    let mut count = 0;
    for gone in [None, Some(1), Some(2), Some(3)] {
        let client = cluster.client().await;
        if let Some(id) = gone {
            // It knows the node, and has read from it
            count += check(&client, "parts", &whole, &of_parts[..3]).await;
            cluster.nodes[id - 1].signal(Signal::KILL);
        }
        count += check(&client, "parts", &whole, &of_parts).await;
        for size in SIZES {
            let places = [0, SMALL, PIECE, CHUNK, CHUNK + SMALL, 2 * CHUNK, size];
            count += check(&client, &size.to_string(), &data(size), &places).await;
        }
        if let Some(id) = gone {
            cluster.nodes[id - 1].exit();
            cluster.nodes[id - 1] = cluster.start_node(id);
            cluster.nodes[id - 1].wait_for("the node runs");
            cluster.until_writable(3).await;
        }
    }
    println!("{count} ranges are right");
}
