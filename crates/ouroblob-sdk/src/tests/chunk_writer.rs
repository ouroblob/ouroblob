use ouroblob_meta::MemoryStore;

use super::*;

#[compio::test]
async fn test_nobody_gets_the_chunks_of_a_writer_that_is_too_slow() {
    let nodes = Rc::new(Nodes::new(MemoryStore::new().connect(), String::new()));
    let owner = ChunkOwner::object("photos", "cat.jpg").expect("the names are fine");
    let new = || ChunkWriter::new(nodes.clone(), 1, &owner);
    new().finish().await.expect("is in time");
    let long_ago = Duration::from_secs(12 * 60 * 60 + 1);
    let Some(before) = Instant::now().checked_sub(long_ago) else { return };
    for started in [(before, SystemTime::now()), (Instant::now(), SystemTime::now() - long_ago)] {
        let slow = ChunkWriter { started, ..new() };
        let result = slow.finish().await;
        assert!(matches!(result, Err(Error::TooSlow)), "{result:?}");
    }
}
