//! Nodes that start on simulated disks.
#![cfg(compio_sim)]

use compio_sim::fs::power_loss;
use ouroblob_integration::node_options;
use ouroblob_integration::plug;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_types::Disk;

#[compio_sim::test]
async fn test_a_disk_is_known_after_a_power_cut() {
    let store = MemoryStore::new();
    plug("/disk1", 7).await.expect("the disk works");
    for _ in 0..2 {
        power_loss();
        let meta = store.connect();
        let ctl = Ctl::start(meta.clone(), node_options(1, &[("/disk1", Disk::Ssd)])).await.expect("starts");
        assert_eq!(ctl.shelves().iter().map(|shelf| shelf.info().id.get()).collect::<Vec<_>>(), [1]);
        meta.end_session();
    }
}
