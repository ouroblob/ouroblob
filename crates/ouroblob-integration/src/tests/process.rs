use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::OpFilter;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::FaultyMeta;
use crate::until_dead;

const NODE: NodeId = NodeId::new(1);
const POINTS: [(CrashPoint, bool); 2] = [(CrashPoint::Before, false), (CrashPoint::After, true)];

#[compio_sim::test]
async fn test_a_process_ends_at_an_operation_on_the_cluster_state() {
    for (point, done) in POINTS {
        let store = MemoryStore::new();
        let meta = FaultyMeta::new(store.connect());
        meta.die_at(2, point);
        let process = async {
            for number in 1..=3 {
                let _ = meta.claim_shelf(ShelfId::new(number), NODE).await;
            }
        };
        assert_eq!(until_dead(process, || meta.is_dead()).await, None);
        let claimed = |number| store.shelf_owner(ShelfId::new(number)).is_some();
        assert_eq!([claimed(1), claimed(2), claimed(3)], [true, done, false]);
    }
}

#[compio_sim::test]
async fn test_a_process_ends_with_the_power() {
    let disk = Disk::current();
    for (point, _) in POINTS {
        let meta = FaultyMeta::new(MemoryStore::new().connect());
        disk.crash_at(1, point, OpFilter::any());
        let process = async {
            let _ = compio::fs::create_dir("/directory").await;
            meta.find_shelf(Uuid::from_u128(1)).await
        };
        assert!(until_dead(process, || disk.is_crashed()).await.is_none());
        assert_eq!(meta.ops(), 0, "it went on after the power cut");
        disk.restart();
    }
}

#[compio_sim::test]
async fn test_a_process_that_lives_ends_with_its_result() {
    assert_eq!(until_dead(async { 7 }, || false).await, Some(7));
}
