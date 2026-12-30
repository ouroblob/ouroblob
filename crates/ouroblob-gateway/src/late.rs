use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;

use crate::answer;
use crate::answer::Answer;
use crate::body::Body;
use crate::s3_error::S3Error;
use crate::xml::DECLARATION;

/// How long work may take before the answer starts without it, and how often it says
/// then that the server is still there. Clients wait for a minute, or less.
const PATIENCE: Duration = Duration::from_secs(10);

/// Work that makes a document.
type Work = Pin<Box<dyn Future<Output = Result<String, S3Error>>>>;

/// Answers with the document that `work` makes. If that takes long, the answer starts
/// with status 200 and has spaces until the work is done, and an error is in its body,
/// as S3 does it for copies.
pub(crate) async fn answer(
    work: impl Future<Output = Result<String, S3Error>> + 'static,
    path: &str,
    request_id: &str,
) -> Result<Answer, S3Error> {
    answer_within(PATIENCE, Box::pin(work), path, request_id).await
}

async fn answer_within(
    patience: Duration,
    work: Work,
    path: &str,
    request_id: &str,
) -> Result<Answer, S3Error> {
    let work = match done_within(patience, work).await {
        Ok(result) => return result.map(answer::xml),
        Err(work) => work,
    };
    let names = (path.to_owned(), request_id.to_owned());
    let spaces = stream::unfold(Some((work, names)), move |state| async move {
        let (work, names) = state?;
        match done_within(patience, work).await {
            Ok(result) => {
                let document = result.unwrap_or_else(|error| {
                    tracing::warn!(request_id = names.1, %error, "a request failed after its answer has started");
                    answer::error_document(&error, &names.0, &names.1)
                });
                let rest = document.strip_prefix(DECLARATION).unwrap_or(&document);
                Some((Bytes::copy_from_slice(rest.as_bytes()), None))
            }
            Err(work) => Some((Bytes::from_static(b" "), Some((work, names)))),
        }
    });
    let mut answer = answer::xml(String::new());
    // Nothing may come before it, not even a space
    *answer.body_mut() = Body::from_pieces(Bytes::from_static(DECLARATION.as_bytes()), spaces);
    Ok(answer)
}

/// Returns the result, or the work itself if it needs longer.
async fn done_within(patience: Duration, work: Work) -> Result<Result<String, S3Error>, Work> {
    match select(work, std::pin::pin!(compio::time::sleep(patience))).await {
        Either::Left((result, _)) => Ok(result),
        Either::Right(((), work)) => Err(work),
    }
}

#[cfg(test)]
#[path = "tests/late.rs"]
mod tests;
