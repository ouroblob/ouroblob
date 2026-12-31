use std::pin::pin;
use std::task::Context;
use std::task::Waker;
use std::time::Duration;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::StreamExt;
use ouroblob::objects::Client;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_meta::MemoryStore;

use super::*;
use crate::Writer;

/// How often a request is polled at most before its client goes away.
const MAX_POLLS: usize = 30;

/// A store without nodes, so that all objects in it are empty.
async fn store() -> impl Store {
    let meta = MemoryStore::new().connect();
    let client = Client::new(MemoryCatalog::new(meta.clone()), meta, "");
    let store = SteadyStore::new(Rc::new(client), Background::new().0);
    store.bucket_create("bucket").await.expect("creates it");
    store
}

/// Polls it so many times, and drops it. What it has started has time to end then.
async fn leave<T>(work: impl Future<Output = T>, polls: usize) {
    {
        let mut work = pin!(work);
        for _ in 0..polls {
            if work.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready() {
                break;
            }
        }
    }
    compio::time::sleep(Duration::from_millis(5)).await;
}

#[compio::test]
async fn test_an_upload_is_completed_without_its_client() {
    for polls in 1..MAX_POLLS {
        let store = store().await;
        let id = store.upload_create("bucket", "a", WriterOptions::default()).await.expect("creates it");
        let upload = Upload { bucket: "bucket".into(), name: "a".into(), id };
        let writer = store.upload_writer(&upload, 1).await.expect("opens it");
        writer.close("1".into(), None).await.expect("closes it");
        let parts = [PartId { number: 1, etag: "1".into() }];
        leave(store.upload_complete(&upload, &parts, "e".into(), None, None), polls).await;
        store.object_head("bucket", "a").await.unwrap_or_else(|error| panic!("{polls}: {error}"));
        assert!(matches!(store.upload_abort(&upload).await, Err(StoreError::NoUpload)), "{polls}");
    }
}

#[compio::test]
async fn test_objects_are_written_and_deleted_without_their_client() {
    let store = store().await;
    for polls in 1..MAX_POLLS {
        let writer = store.object_writer("bucket", "a", WriterOptions::default()).await.expect("opens it");
        leave(writer.close("e".into(), None), polls).await;
        store.object_head("bucket", "a").await.unwrap_or_else(|error| panic!("{polls}: {error}"));
        leave(store.object_delete("bucket", "a", None), polls).await;
        let _ = store.object_head("bucket", "a").await.expect_err("it is deleted");
    }
}

#[compio::test]
async fn test_buckets_and_uploads_go_away_without_their_client() {
    for polls in 1..MAX_POLLS {
        let store = store().await;
        let id = store.upload_create("bucket", "a", WriterOptions::default()).await.expect("creates it");
        let upload = Upload { bucket: "bucket".into(), name: "a".into(), id };
        leave(store.upload_abort(&upload), polls).await;
        let _ = store.part_list(&upload, 0, 1).await.expect_err("it is over");
        leave(store.bucket_delete("bucket"), polls).await;
        let _ = store.bucket_get("bucket").await.expect_err("it is deleted");
    }
}

const SHORT: Duration = Duration::from_millis(50);

#[compio::test]
async fn test_work_goes_on_and_is_waited_for() {
    let (background, mut running) = Background::new();
    let (done, is_done) = oneshot::channel();
    let work = async move {
        sleep(3 * SHORT).await;
        done.send(()).map_err(|()| StoreError::NoObject)
    };
    timeout(SHORT, background.finish(work)).await.expect_err("nobody waits so long");
    drop(background);
    assert_eq!(running.next().await, None);
    is_done.await.expect("it was done before that");
}

#[compio::test]
async fn test_a_panic_is_an_error() {
    let (background, _running) = Background::new();
    let result: Result<(), _> = background.finish(async { panic!("as the test wants") }).await;
    assert!(matches!(result, Err(StoreError::Other(_))));
}
