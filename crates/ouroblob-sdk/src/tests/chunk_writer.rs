use ouroblob_meta::MemoryStore;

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
