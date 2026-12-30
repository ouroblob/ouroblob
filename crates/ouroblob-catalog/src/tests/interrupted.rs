//! Operations on an upload that stop at any step, or have another one in between.

use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use ouroblob_meta::MemoryStore;

use super::*;
use crate::upload::tests::complete;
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
