use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::Error;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Node;
use ouroblob_meta::ShelfStats;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;

/// A cluster where the first who asks for the node of a shelf panics. It counts how often
/// somebody has asked.
#[derive(Debug)]
struct PanicsFirst {
    meta: MemoryMeta,
    asked: Rc<Cell<usize>>,
}

impl Cluster for PanicsFirst {
    async fn node_list(&self) -> Result<Vec<Node>, Error> {
        self.meta.node_list().await
    }

    async fn shelf_owner(&self, shelf: ShelfId) -> Result<Option<NodeId>, Error> {
        self.asked.update(|asked| asked + 1);
        assert!(self.asked.get() > 1, "the test wants this panic");
        self.meta.shelf_owner(shelf).await
    }

    async fn shelf_list(&self) -> Result<Vec<(ShelfId, NodeId)>, Error> {
        self.meta.shelf_list().await
    }

    async fn shelf_stats_list(&self) -> Result<Vec<(ShelfId, ShelfStats)>, Error> {
        self.meta.shelf_stats_list().await
    }

    async fn compactor_stats(&self) -> Result<Option<CompactorStats>, Error> {
        self.meta.compactor_stats().await
    }

    async fn store_time(&self) -> Result<u64, Error> {
        self.meta.store_time().await
    }
}

#[compio::test]
async fn test_after_a_panic_the_same_is_restored_again() {
    let meta = MemoryStore::new().connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let volume = |shelf| GroupVolume {
        shelf: ShelfId::new(shelf),
        volume: ouroblob_types::VolumeId::new(1),
        length: 1 << 20,
    };
    let (data, parity) = ((1..=4).map(volume).collect(), (5..=6).map(volume).collect());
    let group = GroupRecord { id: Uuid::from_u128(1), created_ms: 1, data, parity };
    catalog.group_create(&group).await.expect("the store works");
    let asked = Rc::<Cell<usize>>::default();
    let client = Client::new(catalog, PanicsFirst { meta, asked: asked.clone() }, "");

    let GroupVolume { shelf, volume, .. } = group.data[0];
    let chunk = Chunk { length: 1000, crc32c: 7, offsets: vec![Offset { shelf, volume, position: 4096 }] };
    let read = async || client.chunk_restore(&chunk, 0..10).collect::<Vec<_>>().await;
    assert_eq!(read().await, [None]);
    assert_eq!(asked.get(), 1, "it panicked");
    // There is no node, but it looks for all of them
    assert_eq!(read().await, [None]);
    assert!(asked.get() >= 6, "it asked {} times", asked.get());
    assert_eq!(client.buffers.used(), 0);
}
