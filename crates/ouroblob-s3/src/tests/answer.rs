use std::future::poll_fn;

use futures_channel::oneshot;
use hyper::body::Body as _;

use super::*;

#[test]
fn test_a_change_at_the_same_moment_is_a_conflict_and_no_failed_condition() {
    let error = |error: ouroblob_catalog::Error| {
        let error = S3Error::from(StoreError::from(ouroblob::objects::Error::from(error)));
        (error.code.status().as_u16(), error.code)
    };
    assert_eq!(error(ouroblob_catalog::Error::Conflict), (409, Code::ConditionalRequestConflict));
    assert_eq!(error(ouroblob_catalog::Error::Busy), (503, Code::SlowDown));
    let failed = ouroblob_catalog::Error::ConditionFailed { found: Some("a".into()) };
    assert_eq!(error(failed), (412, Code::PreconditionFailed));
}

#[test]
fn test_a_new_bucket_is_no_reason_to_say_that_there_is_none() {
    let error = ouroblob::objects::Error::BucketReplaced { bucket: "photos".into() };
    let error = S3Error::from(StoreError::from(error));
    assert_eq!((error.code.status().as_u16(), error.code), (503, Code::ServiceUnavailable));
}

/// Clients don't try again by themselves after that.
#[test]
fn test_a_client_hears_that_the_disks_are_full() {
    let error = S3Error::from(StoreError::from(ouroblob::objects::Error::Full));
    assert_eq!((error.code.status().as_u16(), error.code), (507, Code::InsufficientStorage));
}

const SHORT: Duration = Duration::from_millis(20);

/// Returns the next piece of the body of an answer, or nothing at the end.
async fn next(answer: &mut Answer) -> Option<String> {
    let frame = poll_fn(|cx| Pin::new(answer.body_mut()).poll_frame(cx)).await?;
    let data = frame.expect("a piece").into_data().expect("data");
    Some(String::from_utf8(data.to_vec()).expect("text"))
}

/// Returns the end of the body when the work is done only after a space was sent.
async fn end_of_slow(result: Result<String, S3Error>) -> String {
    let (done, wait) = oneshot::channel();
    let work = async { wait.await.expect("it is sent") };
    let mut answer = answer_within(SHORT, Box::pin(work), "/bucket/a", "ID").await.expect("it has started");
    assert_eq!(next(&mut answer).await.as_deref(), Some(DECLARATION));
    assert_eq!(next(&mut answer).await.as_deref(), Some(" "));
    done.send(result).expect("it waits for this");
    let mut end = String::new();
    while let Some(piece) = next(&mut answer).await {
        end += &piece;
    }
    end
}

#[compio::test]
async fn test_fast_work_is_answered_as_ever() {
    let document = format!("{DECLARATION}<a/>");
    let made = document.clone();
    let mut answer = when_done(async { Ok(made) }, "/bucket/a", "ID").await.expect("it is made");
    assert_eq!(next(&mut answer).await, Some(document));
    let failed = when_done(async { Err(S3Error::not_implemented("It")) }, "/bucket/a", "ID").await;
    assert_eq!(failed.err(), Some(S3Error::not_implemented("It")));
}

#[compio::test]
async fn test_slow_work_has_spaces_before_its_answer() {
    let end = end_of_slow(Ok(format!("{DECLARATION}<a/>"))).await;
    assert_eq!(end.trim_start(), "<a/>");
    let end = end_of_slow(Err(S3Error::new(Code::InternalError, "It failed."))).await;
    assert!(end.trim_start().starts_with("<Error><Code>InternalError</Code>"), "{end}");
}
