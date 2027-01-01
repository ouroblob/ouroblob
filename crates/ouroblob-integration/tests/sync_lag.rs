//! What a node says about chunks that aren't on disk yet. This test is alone in its program, as all
//! nodes in it share their metrics.
#![cfg(compio_sim)]

use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::runner::Config;
use futures_util::stream;
use futures_util::stream::StreamExt;
use ouroblob_integration::ServerProcess;
use ouroblob_meta::MemoryStore;
use ouroblob_metrics::Page;
use ouroblob_proto::WriteRequest;

const MINUTE: Duration = Duration::from_secs(60);
const EIO: i32 = 5;

fn metric(name: &str) -> f64 {
    let mut page = Page::default();
    ouroblob_server::metrics(&mut page);
    let text = page.into_text();
    let value = text.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    value.expect("it is there").parse().expect("a number")
}

#[test]
fn test_a_volume_that_is_not_closed_yet_counts() {
    let limit = |builder: &mut compio_sim::Builder| {
        builder.time_limit(MINUTE * 300);
    };
    Config::from_env().configure(limit).run("test_a_volume_that_is_not_closed_yet_counts", volumes);
}

async fn volumes() {
    const LAG: &str = "ouroblob_sync_lag_seconds";
    const FAILED: &str = "ouroblob_sync_failed_total";
    let node = ServerProcess::spawn_with(MemoryStore::new(), 1, false);
    let client = node.client().await;
    let write = async || {
        let data = Bytes::from_static(b"chunk");
        let crc32c = crc32c::crc32c(&data);
        let chunk = WriteRequest { data, crc32c, ..WriteRequest::default() };
        let acks = client.write(stream::iter([chunk])).await.expect("the node works").into_inner();
        assert!(acks.collect::<Vec<_>>().await.remove(0).expect("the disk works").offset.is_some());
        // Until it is on disk
        sleep(Duration::from_secs(12)).await;
        assert!(metric(LAG) < 12.0, "{}", metric(LAG));
    };
    let disk = Disk::from_machine(node.machine());
    let syncs = OpFilter::any().under("/ouroblob/disk1/volumes").kinds([DiskOp::DataSync]);

    // It is closed after about an hour, and hangs. There is no other one, and then there is
    write().await;
    disk.pause_at(1, MINUTE * 30, syncs.clone());
    sleep(MINUTE * 70).await;
    assert!(metric(LAG) > 300.0, "{}", metric(LAG));
    let chunk = WriteRequest { announced: 0, ..WriteRequest::default() };
    client.write(stream::iter([chunk])).await.expect("the node works").into_inner().next().await;
    sleep(MINUTE).await;
    assert!(metric(LAG) > 300.0, "{}", metric(LAG));
    sleep(MINUTE * 30).await;
    assert!(metric(LAG) < 12.0, "{}", metric(LAG));

    // The next one can't be closed
    write().await;
    let failed = metric(FAILED);
    disk.fail_at(1, EIO, syncs);
    sleep(MINUTE * 70).await;
    assert_eq!(metric(FAILED), failed + 1.0);
    assert!(metric(LAG) < 12.0, "{}", metric(LAG));
}
