use compio_sim::fs::CrashPoint;
use ouroblob_meta::Claim;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::FaultyMeta;

const NODE: NodeId = NodeId::new(1);

#[compio_sim::test]
async fn test_only_the_chosen_operation_fails() {
    for (point, done) in [(CrashPoint::Before, false), (CrashPoint::After, true)] {
        let store = MemoryStore::new();
        let meta = FaultyMeta::new(store.connect());
        meta.init().await.expect("nothing fails yet");
        meta.fail_at(2, point);
        for number in 1..=3 {
            let shelf = ShelfId::new(number);
            assert_eq!(meta.is_armed(), number <= 2);
            assert_eq!(meta.claim_shelf(shelf, NODE).await.is_ok(), number != 2);
            assert_eq!(store.shelf_owner(shelf).is_some(), number != 2 || done);
        }
        assert_eq!(meta.ops(), 4);
        // Trying again tells whether it was done
        let claim = meta.claim_shelf(ShelfId::new(2), NODE).await.expect("fails only once");
        assert_eq!(claim, if done { Claim::Kept } else { Claim::New });
    }
}
