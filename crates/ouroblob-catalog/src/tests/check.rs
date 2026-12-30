use ouroblob_meta::MemoryStore;

use super::*;
use crate::MemoryCatalog;

fn check(compared: u64, skipped: u64) -> ShelfCheck {
    ShelfCheck { began_ms: 1, ended_ms: 2, compared, skipped, damaged: 5, other: 6, missing: 7, mended: 8 }
}

#[test]
fn test_the_bytes_of_the_records_do_not_change() {
    let one = "\x08\x01\x10\x02\x18\x03\x20\x04\x28\x05\x30\x06\x38\x07\x40\x08";
    assert_eq!(store(&check(3, 4)).encode_to_vec(), one.as_bytes());
    let shelves = BTreeMap::from([(9, store(&check(3, 4)))]);
    let running = StoredRunning { began_ms: 1, next: Some("n".into()), shelves };
    let expected = format!("\x08\x01\x12\x01n\x1a\x14\x08\x09\x12\x10{one}");
    assert_eq!(running.encode_to_vec(), expected.as_bytes());
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_check_is_kept_until_the_next_one_ends() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    assert_eq!(catalog.check_running().await.expect("works"), None);
    assert!(catalog.check_list().await.expect("works").is_empty());

    let shelves = |checks: [ShelfCheck; 3]| (1..).map(ShelfId::new).zip(checks).collect::<BTreeMap<_, _>>();
    let mut running = RunningCheck { began_ms: 10, next: None, shelves: BTreeMap::new() };
    catalog.check_save(&running).await.expect("works");
    assert_eq!(catalog.check_running().await.expect("works").as_ref(), Some(&running));
    running.next = Some("object:a".into());
    running.shelves = shelves([check(3, 4), check(0, 0), check(0, 9)]);
    catalog.check_save(&running).await.expect("works");
    let other = MemoryCatalog::new(store.connect());
    assert_eq!(other.check_running().await.expect("works").as_ref(), Some(&running));
    assert!(other.check_list().await.expect("works").is_empty(), "it isn't done");

    other.check_end(&running, 20).await.expect("works");
    assert_eq!(catalog.check_running().await.expect("works"), None);
    let ended = |check: ShelfCheck| ShelfCheck { began_ms: 10, ended_ms: 20, ..check };
    let mut expected = shelves([ended(check(3, 4)), ended(check(0, 0)), check(0, 9)]);
    expected.remove(&ShelfId::new(3));
    assert_eq!(catalog.check_list().await.expect("works"), expected);

    // The first shelf was away all the time, and keeps its result
    let next =
        RunningCheck { began_ms: 30, next: None, shelves: shelves([check(0, 7), check(1, 0), check(2, 0)]) };
    catalog.check_end(&next, 40).await.expect("works");
    let found = catalog.check_list().await.expect("works");
    let began: Vec<_> = found.values().map(|check| check.began_ms).collect();
    assert_eq!(began, [10, 30, 30]);
}
