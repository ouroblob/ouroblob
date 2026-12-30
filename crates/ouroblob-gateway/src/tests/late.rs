use std::future::poll_fn;
use std::pin::pin;

use hyper::body::Body as _;

use super::*;
use crate::s3_error::Code;

const SHORT: Duration = Duration::from_millis(20);

/// Returns the body of an answer to work that takes a while.
async fn body(takes: Duration, result: Result<String, S3Error>) -> Result<String, S3Error> {
    let work = async move {
        compio::time::sleep(takes).await;
        result
    };
    let answer = answer_within(SHORT, Box::pin(work), "/bucket/a", "ID").await?;
    let mut body = pin!(answer.into_body());
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
        text.extend_from_slice(&frame.expect("a piece").into_data().expect("data"));
    }
    Ok(String::from_utf8(text).expect("text"))
}

#[compio::test]
async fn test_fast_work_is_answered_as_ever() {
    let document = format!("{DECLARATION}<a/>");
    assert_eq!(body(Duration::ZERO, Ok(document.clone())).await, Ok(document));
    let error = S3Error::not_implemented("It");
    assert_eq!(body(Duration::ZERO, Err(error)).await, Err(S3Error::not_implemented("It")));
}

#[compio::test]
async fn test_slow_work_has_spaces_before_its_answer() {
    let document = format!("{DECLARATION}<a/>");
    let text = body(5 * SHORT, Ok(document)).await.expect("it has started");
    let spaces =
        text.strip_prefix(DECLARATION).and_then(|text| text.strip_suffix("<a/>")).expect("both ends");
    assert!(!spaces.is_empty() && spaces.trim().is_empty(), "{text}");
    let error = S3Error::new(Code::InternalError, "It failed.");
    let text = body(5 * SHORT, Err(error)).await.expect("it has started");
    assert!(text.contains(" <Error><Code>InternalError</Code>"), "{text}");
}
