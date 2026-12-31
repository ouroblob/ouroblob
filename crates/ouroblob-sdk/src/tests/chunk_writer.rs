use ouroblob_meta::DiskStats;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_types::NodeId;

use super::*;

#[compio::test]
async fn test_nobody_gets_the_chunks_of_a_writer_that_is_too_slow() {
    let nodes = Rc::new(Nodes::new(MemoryStore::new().connect(), String::new()));
    let owner =
        ChunkOwner::object(ouroblob_types::Uuid::from_u128(1), "cat.jpg").expect("the names are fine");
    let new = || ChunkWriter::new(nodes.clone(), BufferBudget::default(), 1, &owner);
    new().finish().await.expect("is in time");
    let started = Stopwatch::started_before(MAX_WRITE_TIME);
    let slow = ChunkWriter { started, ..new() };
    let result = slow.finish().await;
    assert!(matches!(result, Err(Error::TooSlow)), "{result:?}");
}

#[compio::test]
async fn test_a_copy_that_is_given_up_gives_its_memory_back_at_once() {
    // A node that takes connections, and never says anything
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("there is a free port");
    let address = silent.local_addr().expect("it has one").to_string();
    let meta = MemoryStore::new().connect();
    let (id, record) = (NodeId::new(1), NodeRecord { data_address: address, ..NodeRecord::default() });
    _ = meta.node_claim(id, record).await.expect("the store works");
    let ssd = DiskStats { shelves: 1, writable: 1, total_bytes: 1 << 40, free_bytes: 1 << 40 };
    let stats = NodeStats { ssd, ..NodeStats::default() };
    meta.node_report(id, stats).await.expect("the store works");

    let owner =
        ChunkOwner::object(ouroblob_types::Uuid::from_u128(1), "cat.jpg").expect("the names are fine");
    let budget = BufferBudget::new(64 << 20);
    let nodes = Rc::new(Nodes::new(meta, String::new()));
    let mut writer = ChunkWriter::new(nodes, budget.clone(), 1, &owner);
    let sizes = [3 << 20, 2 << 20, 1 << 20];
    for size in sizes {
        writer.buffers = budget.take(size as u64);
        writer.send(Bytes::from(vec![7; size])).await.expect("there is room at the door");
    }
    // The first is announced by now, and the others wait in the same stream
    sleep(Duration::from_millis(100)).await;
    assert_eq!(budget.used(), 6 << 20);
    // The last one keeps the stream open
    for left in [3 << 20, 1 << 20] {
        writer.writing.pop_front().expect("it is there").give_up().await;
        assert_eq!(budget.used(), left);
    }
}
