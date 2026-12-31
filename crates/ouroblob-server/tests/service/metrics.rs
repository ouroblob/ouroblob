use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_metrics::Page;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;

use crate::node::Node;

/// Returns a value as it is now. Other tests add to it at the same time.
fn value(line: &str) -> f64 {
    let mut page = Page::default();
    ouroblob_server::metrics(&mut page);
    let text = page.into_text();
    let value = text.lines().find_map(|found| found.strip_prefix(line)?.strip_prefix(' '));
    value.unwrap_or_else(|| panic!("{line} is not in\n{text}")).parse().expect("a number")
}

#[compio::test]
async fn test_calls_and_syncs_are_counted() {
    const WRITES: &str = "ouroblob_node_calls_total{kind=\"chunk_write\",result=\"done\"}";
    const REFUSED: &str = "ouroblob_node_calls_total{kind=\"chunk_read\",result=\"refused\"}";
    const TIMES: &str = "ouroblob_node_calls_seconds_count{kind=\"chunk_read\"}";
    const WRITTEN: &str = "ouroblob_node_bytes_total{kind=\"chunk_write\"}";
    const SYNCS: &str = "ouroblob_sync_seconds_count";
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    let before = [WRITES, REFUSED, TIMES, WRITTEN, SYNCS].map(value);

    let data = Bytes::from(vec![7; 1000]);
    let crc32c = crc32c::crc32c(&data);
    let chunk =
        WriteRequest { data, owner: Bytes::new(), crc32c, sync: false, announced: 0, frees_space: false };
    let acks = client.write(stream::iter([chunk])).await.expect("starts it").into_inner();
    let ack = acks.collect::<Vec<_>>().await.remove(0).expect("writes it");
    // There is another chunk
    let request = ReadRequest { offset: ack.offset, crc32c: crc32c ^ 1, ..ReadRequest::default() };
    client.read(request).await.expect_err("it isn't there");

    let after = [WRITES, REFUSED, TIMES, WRITTEN].map(value);
    for (index, least) in [1.0, 1.0, 1.0, 1000.0].into_iter().enumerate() {
        assert!(after[index] >= before[index] + least, "{index}: {before:?}, {after:?}");
    }
    // It is put on disk a few seconds later
    while value(SYNCS) < before[4] + 1.0 {
        compio::time::sleep(Duration::from_millis(100)).await;
    }
    let lag = value("ouroblob_sync_lag_seconds");
    assert!((0.0..60.0).contains(&lag), "{lag}");
    node.stop().await;
}
