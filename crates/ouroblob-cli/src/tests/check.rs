use std::collections::BTreeMap;

use ouroblob_catalog::RunningCheck;
use ouroblob_meta::MemoryStore;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use super::*;

const HOUR: u64 = 60 * 60 * 1000;

#[compio::test]
async fn test_the_last_check_of_each_shelf_is_told() {
    let meta = MemoryStore::new().connect();
    for shelf in [1, 2] {
        meta.shelf_claim(ShelfId::new(shelf), NodeId::new(1)).await.expect("it is free");
    }
    let (told, is_bad) = tell(&meta, 0).await.expect("works");
    assert!(!is_bad);
    assert_eq!(told.lines().filter(|line| line.contains("never")).count(), 2, "{told}");

    let catalog = RecordCatalog::new(meta.clone());
    let good = ShelfCheck { compared: 1000, ..ShelfCheck::default() };
    let bad = ShelfCheck { compared: 7, skipped: 6, damaged: 5, other: 4, missing: 3, mended: 12, ..good };
    // The node of shelf 9 is away now
    let shelves = BTreeMap::from([(ShelfId::new(1), good), (ShelfId::new(9), bad)]);
    let mut check = RunningCheck { began_ms: HOUR, next: None, shelves };
    catalog.check_end(&check, 2 * HOUR).await.expect("works");
    let (told, is_bad) = tell(&meta, 4 * HOUR).await.expect("works");
    let lines: Vec<Vec<_>> = told.lines().map(|line| line.split_whitespace().collect()).collect();
    assert_eq!(
        lines[1..],
        [
            vec!["1", "3h", "ago", "1000", "0", "0", "0", "0", "0"],
            vec!["2", "never"],
            vec!["9", "3h", "ago", "7", "6", "5", "4", "3", "12"],
        ]
    );
    assert!(!is_bad, "all are replaced");

    check.shelves.insert(ShelfId::new(9), ShelfCheck { mended: 11, ..bad });
    catalog.check_end(&check, 2 * HOUR).await.expect("works");
    let (_, is_bad) = tell(&meta, 80 * HOUR).await.expect("works");
    assert!(is_bad);

    catalog.check_save(&RunningCheck { began_ms: 5 * HOUR, ..check }).await.expect("works");
    let (told, _) = tell(&meta, 80 * HOUR).await.expect("works");
    let last = told.lines().last().expect("there is one");
    assert!(last.contains("3d ago: 1007 copies") && last.contains("12 were bad, and 11 of"), "{last}");
}
