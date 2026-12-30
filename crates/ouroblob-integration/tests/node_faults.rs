//! A node that runs while things go wrong around it.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use ouroblob_integration::RemoteMeta;
use ouroblob_integration::node_options;
use ouroblob_integration::plug;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

/// Enough for the node to deal with all that has happened.
const SETTLED: Duration = Duration::from_secs(65);

#[compio_sim::test]
async fn test_everything_is_reported_again_after_an_answer_got_lost() {
    let store = MemoryStore::new();
    let (session, lossy) = (store.connect(), Rc::new(Cell::new(false)));
    plug("/disk1", 1).await.expect("the disk works");
    let meta = RemoteMeta::new(session.clone(), lossy.clone());
    let options = node_options(1, &[("/disk1", ouroblob_types::Disk::Ssd)]);
    let ctl = Ctl::start(meta, options).await.expect("starts");
    let run = compio::runtime::spawn(async move { ctl.run().await });
    for _ in 0..10 {
        // The next claim is new, but the node may not get to know that
        session.end_session();
        lossy.set(true);
        sleep(Duration::from_secs(11)).await;
        lossy.set(false);
        sleep(SETTLED).await;
        assert!(store.node_stats(NodeId::new(1)).is_some(), "the node was not reported");
        assert!(store.shelf_stats(ShelfId::new(1)).is_some(), "the shelf was not reported");
    }
    drop(run);
}
