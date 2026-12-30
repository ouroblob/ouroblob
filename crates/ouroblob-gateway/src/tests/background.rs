use std::time::Duration;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::StreamExt;

use super::*;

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
