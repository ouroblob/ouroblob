//! Operations on an upload that stop at any step, or have another one in between.

use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Instant;

#[cfg(not(compio_sim))]
use compio::runtime::Runtime;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;

use super::*;
use crate::BucketChange;
use crate::Contents;
use crate::ExpiryRule;
use crate::Headers;
use crate::catalog::tests::chunk;
use crate::catalog::tests::object;
use crate::encoding::StartedUpload;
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
    // There are fewer guards then
    all(catalog.store.config_set(ouroblob_meta::CLUSTER_FORMAT, 2)).expect("works");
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
        let left = all(catalog.store.record_scan("", "\u{ff}", usize::MAX)).expect("lists them");
        let is_fine =
            |key: &str| ["config:", "guard:", "shelf:sequence"].iter().any(|start| key.starts_with(start));
        assert!(left.iter().all(|record| is_fine(&record.key)), "{count}: {left:?}");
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

/// Two complete an upload. One is done, the object is deleted, and then the other goes on for so
/// many steps, and stops for good if that isn't all.
#[test]
fn test_a_deleted_object_is_not_completed_again() {
    for (first, second) in (0..60).flat_map(|first| (0..60).map(move |second| (first, second))) {
        let (catalog, upload) = upload();
        let is_done = {
            let mut slow = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
            let done = steps(slow.as_mut(), first);
            all(complete(&catalog, BUCKET, "a", upload, &PARTS)).expect("completes it");
            all(catalog.object_delete(BUCKET, "a", None)).expect("deletes it");
            done.is_some() || steps(slow, second).is_some()
        };
        if !is_done {
            // It may have written the object, and not have taken it back
            all(catalog.object_drop_empty(BUCKET, "a", Duration::ZERO)).expect("cleans up");
        }
        let object = all(catalog.object_get(BUCKET, "a", Read::Fresh)).expect("asks for it");
        assert_eq!(object, None, "{first} {second}");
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

/// Completes an upload, and stops for good after each step at which the object is there, and the
/// record of the upload as well, as if cleaning up had failed.
fn made_and_not_cleaned() -> Vec<usize> {
    let has_record = |count: &usize| {
        let (catalog, upload) = upload();
        stop_after(&catalog, upload, *count) && is_there(&catalog) && record(&catalog, upload).is_some()
    };
    let counts: Vec<_> = (0..40).filter(has_record).collect();
    assert!(!counts.is_empty());
    counts
}

fn key_of(catalog: &MemoryCatalog, upload: Uuid) -> String {
    all(catalog.upload_object(BUCKET, "a", upload)).expect("the bucket is there").1
}

/// Returns the record of an upload of the object.
fn record(catalog: &MemoryCatalog, upload: Uuid) -> Option<(StartedUpload, StoredRecord)> {
    all(catalog.upload_find(&key_of(catalog, upload), upload)).expect("finds it")
}

fn found(catalog: &MemoryCatalog) -> Option<ObjectRecord> {
    all(catalog.object_get(BUCKET, "a", Read::Fresh)).expect("asks for it")
}

/// Whether the object is there, and was made from this upload.
fn is_there_from(catalog: &MemoryCatalog, upload: Uuid) -> bool {
    found(catalog).is_some_and(|found| found.upload() == Some(upload))
}

/// What others do to the object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Put,
    Delete,
    /// A rule of the bucket deletes it.
    Expire,
}

async fn change(catalog: &MemoryCatalog, change: Change) -> Result<(), Error> {
    match change {
        Change::Put => catalog.object_commit(BUCKET, "a", object(1), Condition::None).await.map(|_| ()),
        Change::Delete => catalog.object_delete(BUCKET, "a", None).await.map(|_| ()),
        Change::Expire => {
            let in_three_days = now_ms() + 3 * 24 * 60 * 60 * 1000;
            catalog.object_expire(BUCKET, "a", in_three_days).await.map(|_| ())
        }
    }
}

/// Completes an upload again and again, as a client does that gets no answer. Nothing may come of it.
fn complete_in_vain(catalog: &MemoryCatalog, upload: Uuid, what: &str) {
    let before = found(catalog);
    for _ in 0..4 {
        let result = all(complete(catalog, BUCKET, "a", upload, &PARTS));
        assert!(matches!(result, Err(Error::NoSuchUpload { .. })), "{what}: {result:?}");
        assert_eq!(found(catalog), before, "{what}");
    }
}

/// One looks what is there, and then stands still. Another one makes the object, which is replaced or
/// deleted, and nobody can clean up. Then the first one goes on.
#[test]
fn test_an_object_that_was_replaced_or_deleted_stays_gone_whoever_goes_on() {
    let mut taken_back = 0;
    for first in made_and_not_cleaned() {
        for what_happens in [Change::Delete, Change::Put, Change::Expire] {
            // One more than the steps of the change before this one
            let mut steps_left = (0..40).flat_map(|slow| (0..30).map(move |count| (slow, count)));
            while let Some((slow, count)) = steps_left.next() {
                let what = format!("{first} {what_happens:?} {slow} {count}");
                let (catalog, upload) = upload();
                let rule = ExpiryRule { is_enabled: true, object_days: Some(1), ..ExpiryRule::default() };
                all(catalog.bucket_configure(BUCKET, BucketChange::Expiry(vec![rule]))).expect("works");
                let mut slow_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
                if steps(slow_one.as_mut(), slow).is_some() || is_there(&catalog) {
                    break; // Later ones have made it, too
                }
                // The other one may find that it is made already
                if !stop_after(&catalog, upload, first) || !is_there(&catalog) {
                    continue;
                }
                let is_over = steps(pin!(change(&catalog, what_happens)), count).is_some();
                if is_there_from(&catalog, upload) {
                    continue;
                }
                let changed = found(&catalog);
                // Nobody is told that it is done while the slow one has written it once more
                let result = loop {
                    if let Some(result) = steps(slow_one.as_mut(), 1) {
                        break result;
                    }
                    if found(&catalog) != changed && record(&catalog, upload).is_some() {
                        taken_back += 1;
                        let third = all(complete(&catalog, BUCKET, "a", upload, &PARTS));
                        assert!(third.is_err(), "{what}: {third:?}");
                    }
                };
                assert!(result.is_err(), "{what}: {result:?}");
                assert_eq!(found(&catalog), changed, "{what}");
                complete_in_vain(&catalog, upload, &what);
                // Then no newer object says any more that this one was there
                all(catalog.object_delete(BUCKET, "a", None)).expect("deletes it");
                complete_in_vain(&catalog, upload, &what);
                if is_over {
                    steps_left.by_ref().take_while(|(_, count)| *count < 29).for_each(drop);
                }
            }
        }
    }
    assert!(taken_back > 0);
}

/// Goes on with an operation until that is so. Returns whether it is, and what the operation says if it
/// has ended.
fn steps_until<F: Future>(mut operation: Pin<&mut F>, is_so: impl Fn() -> bool) -> (bool, Option<F::Output>) {
    while !is_so() {
        if let Some(result) = steps(operation.as_mut(), 1) {
            return (is_so(), Some(result));
        }
    }
    (true, None)
}

/// The client aborts the upload between the last look at it and the write, so the object is there all
/// the same. Another one has looked before that, too, and still writes after the object was deleted.
#[test]
fn test_an_aborted_upload_makes_no_second_object() {
    let (mut aborted, mut taken_back) = (0, 0);
    for (slow, fast) in (0..40).flat_map(|slow| (0..40).map(move |fast| (slow, fast))) {
        let (catalog, upload) = upload();
        let mut slow_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let mut fast_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        if steps(slow_one.as_mut(), slow).is_some()
            || steps(fast_one.as_mut(), fast).is_some()
            || is_there(&catalog)
            || all(catalog.upload_abort(BUCKET, "a", upload)).is_err()
            || !steps_until(fast_one.as_mut(), || is_there_from(&catalog, upload)).0
        {
            continue;
        }
        let (found_record, _) = record(&catalog, upload).expect("it is needed");
        assert!(found_record.aborted_ms.is_some() && found_record.going.is_none(), "{slow} {fast}");
        aborted += 1;
        // Nobody cleans up
        let mut delete = pin!(change(&catalog, Change::Delete));
        assert!(steps_until(delete.as_mut(), || found(&catalog).is_none()).0);
        let (is_back, done) = steps_until(slow_one.as_mut(), || found(&catalog).is_some());
        taken_back += u32::from(is_back);
        let result = done.unwrap_or_else(|| all(slow_one));
        assert!(result.is_err() && found(&catalog).is_none(), "{slow} {fast}: {result:?}");
        complete_in_vain(&catalog, upload, &format!("{slow} {fast}"));
    }
    assert!(aborted > 0 && taken_back > 0, "{aborted} {taken_back}");
}

/// One has begun to complete the upload before its object was there. It goes on, and changes the record
/// of the upload, while another one is about to delete the object, which stops for good right after that.
#[test]
fn test_an_upload_ends_before_its_object_is_gone_whoever_completes_it_meanwhile() {
    let mut renewed = 0;
    for (early, second, third) in
        (0..30).flat_map(|a| (0..12).flat_map(move |b| (0..12).map(move |c| (a, b, c))))
    {
        for goes_on in [true, false] {
            let what = format!("{early} {second} {third} {goes_on}");
            let (catalog, upload) = upload();
            let mut again = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
            let mut fast_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
            let mut delete = pin!(change(&catalog, Change::Delete));
            if steps(again.as_mut(), early).is_some()
                || is_there(&catalog)
                || !steps_until(fast_one.as_mut(), || is_there_from(&catalog, upload)).0
                || steps(delete.as_mut(), second).is_some()
                || !is_there(&catalog)
            {
                continue;
            }
            let version = || record(&catalog, upload).map(|(_, stored)| stored.version);
            let before = version();
            let completed = steps(again.as_mut(), third);
            renewed += u32::from(version() != before);
            assert!(steps_until(delete.as_mut(), || found(&catalog).is_none()).0);
            if goes_on && completed.is_none() {
                _ = all(again);
            }
            assert_eq!(found(&catalog), None, "{what}");
            complete_in_vain(&catalog, upload, &what);
        }
    }
    assert!(renewed > 0);
}

/// A third one has begun to complete the upload before there was an object, and looks again once that is
/// deleted. If it has seen the first object, it is right to say that the upload is complete, but not
/// because of the second one, which is taken back.
#[test]
fn test_nobody_says_that_an_upload_is_complete_whose_object_is_taken_back() {
    // Returns whether the third one says so, if the second object was there then, or wasn't
    let try_at = |slow, early, later, is_back: bool| {
        let (catalog, upload) = upload();
        let mut slow_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let mut third_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let mut fast_one = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        if steps(slow_one.as_mut(), slow).is_some()
            || steps(third_one.as_mut(), early).is_some()
            || is_there(&catalog)
            || !steps_until(fast_one.as_mut(), || is_there_from(&catalog, upload)).0
            || steps(third_one.as_mut(), later).is_some()
        {
            return None;
        }
        let mut delete = pin!(change(&catalog, Change::Delete));
        assert!(steps_until(delete.as_mut(), || found(&catalog).is_none()).0);
        if is_back && !steps_until(slow_one.as_mut(), || found(&catalog).is_some()).0 {
            return None;
        }
        Some(all(third_one).is_ok())
    };
    let mut taken_back = 0;
    for (slow, early, later) in
        (0..30).flat_map(|a| (0..30).flat_map(move |b| (0..12).map(move |c| (a, b, c))))
    {
        if let Some(says_so) = try_at(slow, early, later, true) {
            taken_back += 1;
            assert_eq!(Some(says_so), try_at(slow, early, later, false), "{slow} {early} {later}");
        }
    }
    assert!(taken_back > 0);
}

/// The object is about to be replaced when whoever has made it looks whether its upload is still there.
/// It may wait a moment before it tries again.
#[cfg(not(compio_sim))]
#[test]
fn test_an_object_is_not_taken_back_as_it_is_about_to_be_replaced() {
    let runtime = Runtime::new().expect("starts");
    for (first, second) in (0..40).flat_map(|first| (0..30).map(move |second| (first, second))) {
        let (catalog, upload) = upload();
        all(catalog.object_commit(BUCKET, "a", object(3), Condition::None)).expect("writes it");
        let mut slow = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
        let done = steps(slow.as_mut(), first);
        // It stops there for good
        _ = steps(pin!(change(&catalog, Change::Put)), second);
        let before = found(&catalog).expect("one of them is there");
        let result = done.unwrap_or_else(|| runtime.block_on(slow));
        let after = found(&catalog).expect("nothing is lost");
        let is_made = after.upload() == Some(upload);
        assert!(after.id == before.id || is_made, "{first} {second}");
        assert!(is_made || result.is_err() || after.etag == "1", "{first} {second}: {result:?}");
        all(catalog.part_clean(Duration::ZERO)).expect("cleans up");
        all(read(&catalog, BUCKET, "a")).expect("it has all its parts");
    }
}

/// Somebody completes the upload again while another one replaces or deletes its object.
#[test]
fn test_an_upload_ends_also_if_somebody_completes_it_again_at_the_same_time() {
    for first in made_and_not_cleaned() {
        for what_happens in [Change::Delete, Change::Put] {
            for (second, third) in (0..30).flat_map(|second| (0..30).map(move |third| (second, third))) {
                let what = format!("{first} {what_happens:?} {second} {third}");
                let (catalog, upload) = upload();
                assert!(stop_after(&catalog, upload, first));
                let mut change = pin!(change(&catalog, what_happens));
                let done = steps(change.as_mut(), second);
                let mut again = pin!(complete(&catalog, BUCKET, "a", upload, &PARTS));
                let completed = steps(again.as_mut(), third);
                done.unwrap_or_else(|| all(change)).expect("changes it");
                _ = completed.unwrap_or_else(|| all(again));
                let etag = found(&catalog).map(|found| found.etag);
                assert_eq!(etag.as_deref(), (what_happens == Change::Put).then_some("1"), "{what}");
                complete_in_vain(&catalog, upload, &what);
            }
        }
    }
}

#[test]
fn test_an_upload_that_replaces_the_object_of_another_one_ends_that() {
    for first in made_and_not_cleaned() {
        for count in 0..40 {
            let (catalog, upload) = upload();
            assert!(stop_after(&catalog, upload, first));
            let other = all(start(&catalog, BUCKET, "a", &PARTS));
            let is_over = !stop_after(&catalog, other, count);
            if found(&catalog).and_then(|found| found.upload()) != Some(other) {
                continue;
            }
            complete_in_vain(&catalog, upload, &format!("{first} {count}"));
            assert!(is_there(&catalog));
            // Then no newer object says any more that this one was there
            all(catalog.object_delete(BUCKET, "a", None)).expect("deletes it");
            complete_in_vain(&catalog, upload, &format!("{first} {count}"));
            if is_over {
                break;
            }
        }
    }
}

#[test]
fn test_an_object_that_an_older_version_has_replaced_does_not_come_back() {
    for first in made_and_not_cleaned() {
        let (catalog, upload) = upload();
        assert!(stop_after(&catalog, upload, first));
        let (_, old) = record(&catalog, upload).expect("it is left");
        let mut change = pin!(change(&catalog, Change::Put));
        while is_there_from(&catalog, upload) {
            assert!(steps(change.as_mut(), 1).is_none(), "it cleans up after that");
        }
        // That one ends no uploads, and its cleaning up fails
        let (_, now) = record(&catalog, upload).expect("it is left");
        let written = all(catalog.store.record_put(&old.key, old.value.to_vec(), Some(now.version)));
        assert!(written.expect("works").is_some());
        complete_in_vain(&catalog, upload, &first.to_string());
    }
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

/// Begins a change of something whose data was just written, and stands still after so many
/// steps, until that data may be deleted. Meanwhile, `others` do something. Returns whether
/// the change was done before and in the end, and what it says.
fn stand_still<T: PartialEq, F: Future<Output = Result<(), Error>>>(
    count: usize,
    change: impl FnOnce(Stopwatch) -> F,
    read: impl Fn() -> T,
    others: impl Fn(),
) -> (bool, bool, Result<(), Error>) {
    let before = read();
    let started = Stopwatch::started_before(MAX_WRITE_TIME - Duration::from_millis(20));
    let mut change = pin!(change(started));
    let result = steps(change.as_mut(), count);
    let was_done = read() != before;
    others();
    let before = if was_done { before } else { read() };
    while started.elapsed() < MAX_WRITE_TIME {
        #[allow(clippy::disallowed_methods, reason = "a test may block its thread")]
        std::thread::sleep(Duration::from_millis(5));
    }
    // It may wait a moment before it tries again
    #[cfg(not(compio_sim))]
    let result = result.unwrap_or_else(|| Runtime::new().expect("starts").block_on(change));
    #[cfg(compio_sim)]
    let result = result.unwrap_or_else(|| all(change));
    (was_done, read() != before, result)
}

/// Tries that at each step. Only the write that is already on its way to the store may still
/// come late, and that is one step.
fn check_late(try_at: impl Fn(usize) -> (bool, bool, Result<(), Error>), most_late: usize) {
    let (mut too_slow, mut late) = (0, 0);
    for count in 0..30 {
        let (was_done, is_done, result) = try_at(count);
        match result {
            Ok(()) => late += usize::from(is_done && !was_done),
            Err(error) => {
                assert!(matches!(error, Error::TooSlow), "{count}: {error:?}");
                assert!(!is_done, "{count}: it says that nothing has changed");
                too_slow += 1;
            }
        }
    }
    assert!(too_slow > 0 && late <= most_late, "{too_slow} were too slow, and {late} came late");
}

#[test]
fn test_no_chunk_moves_to_copies_that_may_be_deleted() {
    for is_overtaken in [false, true] {
        let try_at = |count| {
            let catalog = RecordCatalog::new(MemoryStore::new().connect());
            let bucket = all(catalog.bucket_create(BUCKET)).expect("creates it").id;
            let both = NewObject { chunks: vec![chunk(1), chunk(2)], ..object(1) };
            all(catalog.object_commit(BUCKET, "a", both, Condition::None)).expect("writes it");
            let owner = ChunkOwner::object(bucket, "a").expect("a good name");
            let replace = async |from, to, started| {
                let (from, to) = (chunk(from).offsets, chunk(to).offsets);
                catalog.chunk_replace(&owner, &from, &to, started, MAX_WRITE_TIME).await.map(|_| ())
            };
            // Then the write fails, and the record is read again
            let others = || {
                if is_overtaken {
                    all(replace(2, 4, Stopwatch::start())).expect("moves it");
                }
            };
            let read = || all(read(&catalog, BUCKET, "a")).expect("it is there")[0].clone();
            stand_still(count, |started| replace(1, 3, started), read, others)
        };
        check_late(try_at, usize::from(!is_overtaken));
    }
}

#[test]
fn test_no_object_is_made_of_chunks_that_may_be_deleted() {
    // Nothing can wait in the simulated build here
    for is_overtaken in [false, cfg!(not(compio_sim))] {
        let try_at = |count| {
            let catalog = RecordCatalog::new(MemoryStore::new().connect());
            all(catalog.bucket_create(BUCKET)).expect("creates it");
            let commit = async |number, started| {
                let object = NewObject { started, ..object(number) };
                catalog.object_commit(BUCKET, "a", object, Condition::None).await.map(|_| ())
            };
            all(commit(1, None)).expect("writes it");
            let others = || {
                if is_overtaken {
                    all(commit(2, None)).expect("writes it");
                }
            };
            let read = || all(read(&catalog, BUCKET, "a"));
            stand_still(count, |started| commit(3, Some(started)), read, others)
        };
        check_late(try_at, usize::from(!is_overtaken));
    }
}

#[test]
fn test_no_part_is_made_of_chunks_that_may_be_deleted() {
    let try_at = |count| {
        let (catalog, upload) = upload();
        let commit = async |started| {
            let part = NewPart { started: Some(started), ..part(11) };
            catalog.part_commit(BUCKET, "a", upload, 1, part).await
        };
        let read = || all(catalog.part_list(BUCKET, "a", upload, 0, 1)).expect("lists it");
        stand_still(count, commit, read, || {})
    };
    check_late(try_at, 1);
}
