//! Values and entries of journals that hold anything, and all that reads them.

use std::time::Duration;

use bytes::Bytes;
use compio::time::timeout;
use futures_util::StreamExt;
use ouroblob_catalog::Piece;
use ouroblob_catalog::ValueRecord;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::MemoryStore;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use ouroblob_types::Uuid;

use crate::Ouroblob;
use crate::Sequence;
use crate::journal::records;
use crate::objects::Client;
use crate::ouroblob::Catalog;

/// What one input may allocate. Nobody may take what a record or a bundle only claims to have.
const MOST_BYTES: usize = 4 << 20;

/// Returns the records of a bundle in the simplest way.
fn simple(bundle: &[u8]) -> Option<Vec<Vec<u8>>> {
    let number = |at: usize| Some(u32::from_le_bytes(bundle.get(at..at + 4)?.try_into().ok()?) as usize);
    if *bundle.first()? != 1 {
        return None;
    }
    let count = number(1)?;
    let (mut at, mut found) = (5 + 4 * count, Vec::new());
    for index in 0..count {
        let length = number(5 + 4 * index)?;
        found.push(bundle.get(at..at + length)?.to_vec());
        at += length;
    }
    (at == bundle.len() && count > 0).then_some(found)
}

fn bundle(all: &[Vec<u8>]) -> Vec<u8> {
    let mut bundle = vec![1];
    bundle.extend((all.len() as u32).to_le_bytes());
    all.iter().for_each(|record| bundle.extend((record.len() as u32).to_le_bytes()));
    all.iter().for_each(|record| bundle.extend(record));
    bundle
}

#[compio::test]
async fn test_no_bundle_stops_who_reads_it() {
    run(MOST_BYTES, async |random: &mut Random| {
        let mut all: Vec<_> = (0..random.below(6)).map(|_| random.bytes(0..40)).collect();
        if random.once_in(20) {
            all.resize(random.below(1000), Vec::new());
        }
        let mut stored = bundle(&all);
        if random.once_in(4) {
            stored = random.bytes(0..60);
        } else if !random.once_in(4) {
            random.damage(&mut stored);
        }
        if random.once_in(4) && stored.len() >= 5 {
            // As many records as nobody has
            stored[1..5].copy_from_slice(&(random.number() as u32).to_le_bytes());
        }
        let found = records(&Bytes::from(stored.clone()));
        let found = found.map(|found| found.iter().map(|record| record.to_vec()).collect::<Vec<_>>());
        assert_eq!(found, simple(&stored), "{stored:?}");
    })
    .await;
}

/// Calls all that reads values and journals, without a node that has their data. Whatever is stored, it
/// only has to come back.
#[compio::test]
async fn test_no_stored_value_stops_who_reads_it() {
    let store = MemoryStore::new();
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    let keys = namespace.connect("the test");
    run(MOST_BYTES, async |random: &mut Random| {
        let meta = store.connect();
        let client = Client::new(Catalog::new(meta.clone()), meta.clone(), "");
        let ouroblob = Ouroblob::new(client, meta, namespace.connect("a client"), Uuid::from_u128(1));
        let entry = |number: u64| format!("a:journal-{number:020}");
        let numbers = [1, 2, random.number()];
        for key in ["a".to_owned(), "b/c".to_owned()].into_iter().chain(numbers.map(entry)) {
            let piece = |random: &mut Random| Piece {
                id: Uuid::from_u128(random.number().into()),
                size: if random.once_in(2) { 0 } else { random.number() },
                extents: Vec::new(),
            };
            let mut value = ValueRecord {
                pieces: (0..random.below(3)).map(|_| piece(random)).collect(),
                ..ValueRecord::default()
            };
            // What an entry of a journal says about itself
            for name in ["first-try", "records"] {
                let number = if random.once_in(2) { ouroblob_meta::now_ms() } else { random.number() };
                value.attributes.insert(name.to_owned(), number.to_string());
            }
            let mut stored = value.encode(&[]);
            if random.once_in(2) {
                random.damage(&mut stored);
            }
            let partition = key.contains(":journal").then(|| "a".to_owned());
            let put = KeyPut { key, value: stored.into(), partition, ..KeyPut::default() };
            keys.put(put).await.expect("writes it");
        }

        let moment = Duration::from_millis(1);
        for key in ["a", "b/c"] {
            let _ = ouroblob.head(key).await;
            if let Ok(Some(found)) = ouroblob.get(key).await {
                let _ = timeout(moment, found.value.bytes()).await;
            }
            for (start, end) in [(0, 1), (random.number(), random.number())] {
                if let Ok(Some(found)) = ouroblob.get(key).range(start..end.max(start)).await {
                    let _ = timeout(moment, found.value.bytes()).await;
                }
            }
            let _ = ouroblob.update(key).attribute("a", "b").await;
        }
        let _: Vec<_> = ouroblob.list("", "").collect().await;
        let _: Vec<_> = ouroblob.scan("", "").collect().await;
        let mut events = ouroblob.watch("").prefix().with_current().await.expect("it is there");
        let _ = timeout(moment, async { while events.next().await.is_some() {} }).await;
        let journal = ouroblob.journal("a");
        for from in [0, 1, random.number()] {
            let _ = timeout(moment, journal.read(Sequence(from)).collect::<Vec<_>>()).await;
            let _ = timeout(moment, journal.follow(Sequence(from)).collect::<Vec<_>>()).await;
        }
        let _ = journal.trim(Sequence(random.number())).await;
        for key in ["a", "b/c"] {
            let _ = ouroblob.delete(key).await;
        }
        ouroblob.close().await.expect("closes");
        keys.delete_range("", "", None).await.expect("deletes them");
    })
    .await;
}
