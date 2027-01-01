use std::time::Duration;

use ouroblob_meta::MemoryStore;
use ouroblob_meta::NewShelf;
use ouroblob_meta::WriteFault;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;

use super::*;
use crate::Condition;
use crate::MemoryCatalog;
use crate::NewObject;
use crate::upload::tests::complete;
use crate::upload::tests::start;

const BUCKET: &str = "photos";
const SHARDS: u64 = 4;

fn is_lost(result: Result<impl std::fmt::Debug, Error>) -> bool {
    matches!(result, Err(Error::RecordsLost { .. }))
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_what_is_left_of_a_lost_bucket_stays_until_the_loss_is_accepted() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    catalog.guards_check().await.expect("works");
    catalog.bucket_create(BUCKET).await.expect("creates it");
    for index in 0..40 {
        let object = NewObject::default();
        catalog.object_commit(BUCKET, &index.to_string(), object, Condition::None).await.expect("writes it");
    }
    store.lose_shard(&key::bucket(BUCKET).expect("a good name"), SHARDS);

    let objects = async || {
        let end = key::after(key::OBJECTS);
        catalog.store.record_scan(key::OBJECTS, &end, 100).await.expect("works").len()
    };
    let left = objects().await;
    assert!((1..40).contains(&left), "{left}");
    for _ in 0..3 {
        assert!(is_lost(catalog.bucket_clean(Duration::ZERO).await));
        assert!(is_lost(catalog.guards_check().await));
    }
    assert_eq!(objects().await, left);

    let lost = catalog.guards_lost().await.expect("works");
    assert_eq!(catalog.guards_renew().await.expect("works"), lost);
    catalog.guards_check().await.expect("all are there again");
    assert_eq!(catalog.bucket_clean(Duration::ZERO).await.expect("works"), left);
    assert_eq!(catalog.guards_renew().await.expect("works"), 0);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_parts_whose_upload_or_object_is_lost_stay() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    catalog.guards_check().await.expect("works");
    catalog.bucket_create(BUCKET).await.expect("creates it");
    let upload = start(&catalog, BUCKET, "a", &[(1, 1), (2, 2)]).await;
    complete(&catalog, BUCKET, "a", upload, &[(1, 1), (2, 2)]).await.expect("completes it");
    assert_eq!(catalog.part_clean(Duration::ZERO).await.expect("nothing to do"), 0);
    let end = key::after(key::OBJECTS);
    let object = catalog.store.record_scan(key::OBJECTS, &end, 1).await.expect("works").remove(0);
    store.lose_shard(&object.key, 64);
    let parts = catalog.part_chunks(None, 10).await.expect("works").len();
    assert!(parts > 0, "{upload}");
    assert!(is_lost(catalog.part_clean(Duration::ZERO).await));
    assert_eq!(catalog.part_chunks(None, 10).await.expect("works").len(), parts);
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_creation_that_was_cut_off_goes_on() {
    for (format, kind) in [(2, Kind::Old), (3, Kind::Even)] {
        let count = kind.keys().len();
        // In the first round, between the rounds, and in the second one
        for writes in [0, 1, count / 2, count - 1, count, count + 1, 2 * count - 1] {
            let store = MemoryStore::new();
            let catalog = MemoryCatalog::new(store.connect());
            catalog.store.config_set(CLUSTER_FORMAT, format).await.expect("works");
            store.fail_write(writes, WriteFault::Away);
            assert!(catalog.guards_check().await.is_err());
            store.set_away(false);
            assert_eq!(catalog.guards_lost().await.expect("works"), 0);
            catalog.guards_check().await.expect("it goes on");
            assert_eq!(catalog.guards_now().await.expect("works").0, kind);
            store.lose_shard("bucket:photos", 64);
            assert!(is_lost(catalog.guards_check().await));
        }
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_the_old_guards_count_until_the_new_ones_are_confirmed() {
    let count = guard_keys().len();
    for (writes, shows_old) in [(0, true), (count / 2, true), (count, true), (count + 1, false)] {
        let store = MemoryStore::new();
        let catalog = MemoryCatalog::new(store.connect());
        catalog.store.config_set(CLUSTER_FORMAT, 2).await.expect("works");
        catalog.guards_check().await.expect("works");
        catalog.store.config_set(CLUSTER_FORMAT, 3).await.expect("works");
        store.fail_write(writes, WriteFault::Away);
        assert!(catalog.guards_check().await.is_err());
        store.set_away(false);
        let old = catalog.store.record_scan(GUARDS, &key::after(GUARDS), 1).await.expect("works").remove(0);
        assert!(catalog.store.record_delete(&old.key, old.version).await.expect("works"));
        // Nobody makes new ones after a loss, which would hide it
        assert_eq!(is_lost(catalog.guards_check().await), shows_old, "{writes}");
        assert_eq!(catalog.guards_renew().await.expect("works"), usize::from(shows_old));
        catalog.guards_check().await.expect("all are there again");
        assert_eq!(catalog.guards_now().await.expect("works").0, Kind::Even);
    }
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_a_loss_is_noticed_once_one_guard_is_confirmed() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    catalog.guards_write(Kind::Even, &Found::new(), false).await.expect("works");
    let mut found = catalog.guards_find(Kind::Even).await.expect("works");
    // Only one gets there
    let confirmed = StoredGuard { is_confirmed: true }.encode_to_vec();
    let (first, (version, _)) = found.pop_first().expect("all are there");
    catalog.store.record_put(&first, confirmed, Some(version)).await.expect("works").expect("is the same");
    let (last, (version, _)) = found.pop_last().expect("all are there");
    assert!(catalog.store.record_delete(&last, version).await.expect("works"));
    assert!(is_lost(catalog.guards_check().await));
    assert!(is_lost(catalog.guards_check().await), "it isn't written again");
}

#[cfg_attr(compio_sim, compio_sim::test)]
#[cfg_attr(not(compio_sim), compio::test)]
async fn test_no_disk_gets_the_number_of_another_after_a_loss() {
    let store = MemoryStore::new();
    let meta = store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let register = async |uuid: u128| {
        let shelf = NewShelf {
            uuid: Uuid::from_u128(uuid),
            disk: Disk::Ssd,
            zone: String::new(),
            capacity_bytes: 1,
            serial: String::new(),
            filesystem: String::new(),
            device: String::new(),
        };
        meta.shelf_register(shelf).await.map(|shelf| shelf.id.get())
    };
    catalog.guards_check().await.expect("works");
    for uuid in 1..=20 {
        assert_eq!(register(uuid).await.expect("works"), uuid as u64 + 1);
    }
    store.lose_shard("shelf:sequence", 64);
    for _ in 0..2 {
        assert!(matches!(register(21).await, Err(ouroblob_meta::Error::SequenceLost)));
    }
    catalog.guards_renew().await.expect("works");
    assert!(register(21).await.expect("works") > 10_000);
}
