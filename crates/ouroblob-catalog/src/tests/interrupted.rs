//! Operations on an upload that stop at any step, or have another one in between.

use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Instant;

use ouroblob_meta::MemoryStore;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;

use super::*;
use crate::Contents;
use crate::Headers;
use crate::catalog::tests::chunk;
use crate::catalog::tests::object;
use crate::key;
use crate::object::FirstTry;
use crate::upload::tests::complete;
use crate::upload::tests::part;
use crate::upload::tests::read;
use crate::upload::tests::start;

const BUCKET: &str = "abc";
const PARTS: [(u32, u64); 2] = [(1, 10), (2, 20)];

/// Goes on with an operation for so many steps: each is one call of the store.
fn steps<F: Future>(mut operation: Pin<&mut F>, count: usize) -> Option<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    (0..count).find_map(|_| match operation.as_mut().poll(&mut context) {
        Poll::Ready(result) => Some(result),
        Poll::Pending => None,
    })
}

/// Does all of an operation.
fn all<T>(operation: impl Future<Output = T>) -> T {
    steps(pin!(operation), 10_000).expect("it doesn't wait for anything")
}

/// Starts an upload with parts, in a store of its own.
fn upload() -> (MemoryCatalog, Uuid) {
    let catalog = RecordCatalog::new(MemoryStore::new().connect());
    all(catalog.bucket_create(BUCKET)).expect("creates it");
    let upload = all(start(&catalog, BUCKET, "a", &PARTS));
    (catalog, upload)
}

/// Begins to complete an upload and stops after so many steps. Returns whether that was
/// before the end.
fn stop_after(catalog: &MemoryCatalog, upload: Uuid, count: usize) -> bool {
    steps(pin!(complete(catalog, BUCKET, "a", upload, &PARTS)), count).is_none()
}

fn is_listed(catalog: &MemoryCatalog) -> bool {
    !all(catalog.upload_list(BUCKET, "", None, 10)).expect("lists them").is_empty()
}

/// Reads the object with all its parts, and returns whether it is there.
fn is_there(catalog: &MemoryCatalog) -> bool {
    let found = all(read(catalog, BUCKET, "a"));
    found.is_some_and(|chunks| {
        assert_eq!(chunks.len(), 2);
        true
    })
}

#[test]
fn test_an_upload_can_be_completed_again_wherever_that_stopped() {
    for count in 0.. {
        let (catalog, upload) = upload();
        if !stop_after(&catalog, upload, count) {
            assert!(count > 10, "it has more steps than {count}");
            return;
        }
        assert_eq!(is_listed(&catalog), !is_there(&catalog), "{count}");
        if is_listed(&catalog) {
            let parts = all(catalog.part_list(BUCKET, "a", upload, 0, 10)).expect("lists them");
            assert_eq!(parts.len(), 2);
        }
        let parts = PARTS.map(|(number, data)| (number, data.to_string()));
        assert_eq!(all(catalog.upload_parts(BUCKET, "a", upload, &parts)).expect("finds them").len(), 2);
        all(complete(&catalog, BUCKET, "a", upload, &PARTS)).expect("completes it");
        assert!(is_there(&catalog) && !is_listed(&catalog), "{count}");
    }
}

#[test]
fn test_an_upload_can_be_aborted_until_its_object_is_there() {
    for count in 0.. {
        let (catalog, upload) = upload();
        if !stop_after(&catalog, upload, count) {
            return;
        }
        let was_there = is_there(&catalog);
        let result = all(catalog.upload_abort(BUCKET, "a", upload));
        assert_eq!(is_there(&catalog), was_there, "{count}");
        assert!(!is_listed(&catalog));
        if was_there {
            assert!(matches!(result, Err(Error::NoSuchUpload { .. })), "{count}: {result:?}");
            continue;
        }
        result.expect("aborts it");
        let result = all(complete(&catalog, BUCKET, "a", upload, &PARTS));
        assert!(matches!(result, Err(Error::NoSuchUpload { .. })), "{count}: {result:?}");
        all(catalog.bucket_delete(BUCKET)).expect("it is empty");
        all(catalog.part_clean(Duration::ZERO)).expect("cleans up");
        let left = all(catalog.store.record_scan("", "\u{ff}", 100)).expect("lists them");
        assert!(left.iter().all(|record| record.key.starts_with("config:")), "{count}: {left:?}");
    }
}

#[test]
fn test_two_can_complete_an_upload_at_once() {
    for (first, second) in (0..60).flat_map(|first| (0..60).map(move |second| (first, second))) {
        let (catalog, upload) = upload();
        let mut one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let mut two = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let one_done = steps(one.as_mut(), first);
        let two_done = steps(two.as_mut(), second);
        one_done.unwrap_or_else(|| all(one)).expect("completes it");
        two_done.unwrap_or_else(|| all(two)).expect("completes it");
        assert!(is_there(&catalog) && !is_listed(&catalog), "{first} {second}");
    }
}

#[test]
fn test_an_object_is_whole_if_its_upload_is_aborted_at_the_same_time() {
    for (first, second) in (0..60).flat_map(|first| (0..60).map(move |second| (first, second))) {
        let (catalog, upload) = upload();
        let mut complete = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let mut abort = pin!(catalog.upload_abort(BUCKET, "a", upload));
        let completed = steps(complete.as_mut(), first);
        let aborted = steps(abort.as_mut(), second);
        let completed = completed.unwrap_or_else(|| all(complete));
        let aborted = aborted.unwrap_or_else(|| all(abort));
        assert!(completed.is_ok() || aborted.is_ok(), "{first} {second}");
        assert_eq!(is_there(&catalog), completed.is_ok(), "{first} {second}");
        all(catalog.part_clean(Duration::ZERO)).expect("cleans up");
        assert_eq!(is_there(&catalog), completed.is_ok(), "{first} {second}");
        assert!(!is_listed(&catalog));
    }
}

#[test]
fn test_cleaning_up_takes_nothing_from_an_upload_that_is_completed_again() {
    for (first, second) in (1..40).flat_map(|first| (0..40).map(move |second| (first, second))) {
        let (catalog, upload) = upload();
        let old = all(catalog.object_commit(BUCKET, "a", object(1), Condition::None));
        assert_eq!(old.expect("writes it"), None);
        if !stop_after(&catalog, upload, first) {
            continue;
        }
        let mut clean = pin!(catalog.part_clean(Duration::ZERO));
        let cleaned = steps(clean.as_mut(), second);
        let completed = all(complete(&catalog, BUCKET, "a", upload, &PARTS));
        cleaned.unwrap_or_else(|| all(clean)).expect("cleans up");
        let found = all(read(&catalog, BUCKET, "a")).expect("either is there").len();
        // It may have been completed before it stopped
        assert!(found == 2 || completed.is_err(), "{first} {second}: {completed:?}");
    }
}

#[test]
fn test_an_object_is_not_written_once_its_upload_may_be_cleaned_up() {
    let (catalog, upload) = upload();
    assert!(stop_after(&catalog, upload, 1));
    let (bucket, key) = all(catalog.upload_object(BUCKET, "a", upload)).expect("the bucket is there");
    let object = ObjectRecord {
        id: Uuid::new_v4(),
        created_ms: 1,
        size: 0,
        etag: String::new(),
        checksum: None,
        headers: Headers::new(),
        metadata: Headers::new(),
        tags: Headers::new(),
        tagged: None,
        contents: Contents::Parts { upload, parts: Vec::new() },
        replaced: Vec::new(),
    };
    let place = |watch| {
        let (first, time) = (FirstTry { over: None }, (Some(watch), Instant::now()));
        all(catalog.object_place(bucket, &key, &object, Condition::None, Some(&first), time))
    };
    let result = place(Stopwatch::started_before(MAX_WRITE_TIME));
    assert!(matches!(result, Err(Error::TooSlow)), "{result:?}");
    assert!(place(Stopwatch::start()).is_ok());
}

#[test]
fn test_an_upload_is_never_completed_with_other_parts_than_those_asked_for() {
    let mut made = 0;
    for count in 0.. {
        let (catalog, upload) = upload();
        let mut old = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        if steps(old.as_mut(), count).is_some() {
            break;
        }
        // The client has given up, but the gateway goes on after a while
        let written = all(catalog.part_commit(BUCKET, "a", upload, 1, part(11)));
        let parts = [(1, 11), PARTS[1]];
        for (parts, data) in [(&parts[..], [11, 20].as_slice()), (&PARTS[1..], &[20])] {
            let result = all(complete(&catalog, BUCKET, "a", upload, parts));
            let found = all(read(&catalog, BUCKET, "a"));
            let expected = data.iter().map(|data| chunk(*data)).collect::<Vec<_>>();
            assert_eq!(result.is_ok(), found == Some(expected), "{count}: {result:?} {found:?}");
            if found.is_some() && result.is_err() {
                assert!(matches!(result, Err(Error::NoSuchUpload { .. })), "{count}: {result:?}");
                made += 1;
            }
        }
        _ = written;
        let result = all(old);
        assert_eq!(result.is_ok(), all(read(&catalog, BUCKET, "a")) == Some(vec![chunk(10), chunk(20)]));
    }
    assert!(made > 0);
}

#[test]
fn test_an_upload_is_not_thrown_away_if_the_object_has_changed_since_it_stopped() {
    let mut conflicts = 0;
    for (count, is_deleted) in (0..40).flat_map(|count| [(count, false), (count, true)]) {
        let (catalog, upload) = upload();
        let commit = |number| all(catalog.object_commit(BUCKET, "a", object(number), Condition::None));
        commit(1).expect("writes it");
        if !stop_after(&catalog, upload, count) {
            continue;
        }
        if is_deleted {
            all(catalog.object_delete(BUCKET, "a", None)).expect("deletes it");
        } else {
            commit(2).expect("writes it");
        }
        let mut result = all(complete(&catalog, BUCKET, "a", upload, &PARTS));
        if matches!(result, Err(Error::Busy)) {
            conflicts += 1;
            assert!(is_listed(&catalog), "{count}");
            let found = all(read(&catalog, BUCKET, "a")).map_or(0, |chunks| chunks.len());
            assert_eq!(found, usize::from(!is_deleted), "{count}");
            result = all(complete(&catalog, BUCKET, "a", upload, &PARTS));
        }
        match result {
            Ok(_) => assert!(is_there(&catalog) && !is_listed(&catalog), "{count}"),
            // The first one had made the object, and that was replaced
            Err(error) => assert!(matches!(error, Error::NoSuchUpload { .. }), "{count}: {error:?}"),
        }
    }
    assert!(conflicts > 0);
}

/// Makes an object that has lost all its parts, as the compactor finds it, and an upload.
fn empty_object() -> (MemoryCatalog, Uuid) {
    let (catalog, gone) = upload();
    all(complete(&catalog, BUCKET, "a", gone, &PARTS)).expect("completes it");
    for (number, _) in PARTS {
        all(catalog.record_remove(&key::part(gone, number).expect("a good number"))).expect("deletes it");
    }
    let upload = all(start(&catalog, BUCKET, "a", &PARTS));
    (catalog, upload)
}

#[test]
fn test_nothing_is_confirmed_that_the_compactor_has_deleted() {
    // Each is stopped after each of its steps, while the other one does all of its own
    for is_compactor_first in [false, true] {
        for change in 0..4 {
            let (mut done, mut unsure) = (0, 0);
            for count in 0.. {
                let (catalog, upload) = empty_object();
                let mut user = pin!(async {
                    let condition = if change == 1 { Condition::IfMatch("whole") } else { Condition::None };
                    match change {
                        0 | 1 => catalog.object_commit(BUCKET, "a", object(1), condition).await.map(|_| ()),
                        2 => complete(&catalog, BUCKET, "a", upload, &PARTS).await.map(|_| ()),
                        _ => catalog.object_delete(BUCKET, "a", None).await.map(|_| ()),
                    }
                });
                let mut compactor = pin!(catalog.object_drop_empty(BUCKET, "a", Duration::ZERO));
                let (result, dropped, is_over) = if is_compactor_first {
                    let dropped = steps(compactor.as_mut(), count);
                    let is_over = dropped.is_some();
                    (all(user), dropped.unwrap_or_else(|| all(compactor)), is_over)
                } else {
                    let result = steps(user.as_mut(), count);
                    let is_over = result.is_some();
                    let dropped = all(compactor);
                    (result.unwrap_or_else(|| all(user)), dropped, is_over)
                };
                dropped.expect("the store works");
                let found = all(catalog.object_get(BUCKET, "a", Read::Fresh)).expect("reads it");
                match (&result, change) {
                    (Ok(()), 3) => assert_eq!(found, None, "{count}"),
                    (Ok(()), 2) => assert_eq!(all(read(&catalog, BUCKET, "a")).map(|all| all.len()), Some(2)),
                    (Ok(()), _) => assert_eq!(found.expect("it is confirmed").etag, "1", "{count}"),
                    // Then the user knows that it isn't sure, and a client asks again
                    (Err(Error::Busy), 0 | 2) => unsure += 1,
                    (Err(Error::Conflict | Error::ConditionFailed { .. }), 1) => unsure += 1,
                    (Err(error), _) => panic!("{change} {count}: {error:?}"),
                }
                done += u32::from(result.is_ok());
                if is_over {
                    break;
                }
            }
            assert!(done > 0, "{change}");
            // A condition also fails once the compactor is done
            let is_unsure = if is_compactor_first { change == 1 } else { change < 3 };
            assert_eq!(unsure > 0, is_unsure, "{change} {is_compactor_first} {unsure}");
        }
    }
}
