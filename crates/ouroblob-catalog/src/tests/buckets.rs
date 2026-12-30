//! Buckets that are deleted and created again while objects are written.

use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use ouroblob_meta::MemoryStore;

use super::*;
use crate::catalog::tests::object;
use crate::list::tests::numbers;

const BUCKET: &str = "abc";

#[derive(Debug, PartialEq, Eq)]
enum Done {
    Committed(bool),
    Changed,
}

#[test]
fn test_an_object_stays_if_its_bucket_is_deleted_and_created_again() {
    let mut next = numbers();
    let mut kept = 0;
    for round in 0..20_000 {
        let catalog: MemoryCatalog = RecordCatalog::new(MemoryStore::new().connect());
        let commit = async |number| {
            let result = catalog.object_commit(BUCKET, "a", object(number), Condition::None).await;
            Done::Committed(result.is_ok())
        };
        let change = async || {
            _ = catalog.bucket_delete(BUCKET).await;
            _ = catalog.bucket_create(BUCKET).await;
            Done::Changed
        };
        let mut create: Pin<Box<dyn Future<Output = Done>>> = Box::pin(change());
        let mut context = Context::from_waker(Waker::noop());
        while create.as_mut().poll(&mut context).is_pending() {}

        let mut running: Vec<Pin<Box<dyn Future<Output = Done>>>> =
            vec![Box::pin(commit(1)), Box::pin(commit(2)), Box::pin(change())];
        let mut is_kept = false;
        while !running.is_empty() {
            let index = next(running.len());
            if let Poll::Ready(done) = running[index].as_mut().poll(&mut context) {
                is_kept |= done == Done::Committed(true);
                drop(running.swap_remove(index));
            }
        }
        let mut get = pin!(catalog.object_get(BUCKET, "a", Read::Fresh));
        let found = loop {
            if let Poll::Ready(found) = get.as_mut().poll(&mut context) {
                break found.expect("reads it");
            }
        };
        assert_eq!(found.is_some(), is_kept, "{round}");
        kept += usize::from(is_kept);
    }
    assert!((1..20_000).contains(&kept), "{kept}");
}
