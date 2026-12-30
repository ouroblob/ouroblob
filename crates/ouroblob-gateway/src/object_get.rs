use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::CONTENT_LENGTH;
use hyper::header::CONTENT_RANGE;
use hyper::header::HeaderValue;
use hyper::header::RANGE;

use crate::Object;
use crate::ObjectReader;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Body;
use crate::answer::S3Error;
use crate::checksum::Sum;
use crate::conditions;
use crate::conditions::Verdict;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_headers;
use crate::unsupported;

impl<S: Store> Gateway<S> {
    /// Answers with an object or a range of it, or for HEAD only with what is known
    /// about it.
    pub(crate) async fn get_object(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        unsupported::check_version(call.query)?;
        if let Some(number) = call.query.get("partNumber") {
            return self.get_part(bucket, name, number, call).await;
        }
        let head = async || self.store.object_head(bucket, name).await;
        let mut range = range_header(call.headers);
        if range.is_some()
            && call.headers.contains_key("if-range")
            && !conditions::allows_range(call.headers, &head().await?)
        {
            range = None;
        }
        if call.method == Method::HEAD {
            return Ok(describe(&head().await?, range, call)?.0);
        }
        let reader = match self.store.object_reader(bucket, name, range).await {
            // The conditions come first, and then this is the error
            Err(StoreError::OutsideRange) => return Ok(describe(&head().await?, range, call)?.0),
            reader => reader?,
        };
        let (mut answer, size) = describe(reader.object(), range, call)?;
        if let Some(size) = size {
            *answer.body_mut() = Body::from_reader(reader, size);
        }
        Ok(answer)
    }
}

/// Makes the answer without its body, and returns how long that is, if there is one.
pub(crate) fn describe(
    object: &Object,
    range: Option<Range>,
    call: &Call<'_>,
) -> Result<(Answer, Option<u64>), S3Error> {
    match conditions::check(call.headers, "", object) {
        Verdict::Failed => return Err(StoreError::ConditionFailed.into()),
        Verdict::NotModified => {
            let mut answer = answer::empty(StatusCode::NOT_MODIFIED);
            object_headers::write_version(object, answer.headers_mut());
            return Ok((answer, None));
        }
        Verdict::Read => {}
    }
    let mut answer = answer::empty(StatusCode::OK);
    object_headers::write(object, call.query, answer.headers_mut())?;
    let mut size = object.size;
    if let Some(range) = range {
        let range = range.resolve(object.size).ok_or(StoreError::OutsideRange)?;
        size = range.end - range.start;
        let text = format!("bytes {}-{}/{}", range.start, range.end - 1, object.size);
        let text = HeaderValue::try_from(text).expect("it has only plain characters");
        answer.headers_mut().insert(CONTENT_RANGE, text);
        *answer.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    // With a part of the data, a client would take it for the checksum of that part
    if wants_checksum(call)
        && size == object.size
        && let Some(sum) = object.checksum.as_deref().and_then(Sum::parse)
    {
        sum.write(answer.headers_mut());
    }
    answer.headers_mut().insert(CONTENT_LENGTH, size.into());
    Ok((answer, Some(size)))
}

pub(crate) fn wants_checksum(call: &Call<'_>) -> bool {
    call.headers.get("x-amz-checksum-mode").is_some_and(|mode| mode == "ENABLED")
}

/// Reads the range header. As in HTTP, one that can't be read counts for nothing.
pub(crate) fn range_header(headers: &HeaderMap) -> Option<Range> {
    let range = headers.get(RANGE)?.to_str().ok()?.strip_prefix("bytes=")?;
    parse_range(range)
}

/// Reads a range such as `0-9`, `10-` or `-10`.
pub(crate) fn parse_range(range: &str) -> Option<Range> {
    let number = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit()).then(|| text.parse().ok())?;
    match range.trim().split_once('-')? {
        ("", length) => Some(Range::Last(number(length)?)),
        (first, "") => Some(Range::From(number(first)?)),
        (first, last) => {
            let (first, last) = (number(first)?, number(last)?);
            (first <= last).then_some(Range::Between(first, last))
        }
    }
}

#[cfg(test)]
#[path = "tests/object_get.rs"]
mod tests;
