use hyper::HeaderMap;
use hyper::Method;
use hyper::header::CONTENT_LENGTH;
use hyper::header::HeaderValue;

use crate::Object;
use crate::ObjectPart;
use crate::ObjectReader;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::answer::Answer;
use crate::body::Body;
use crate::checksum::Sum;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_get::describe;
use crate::object_get::range_header;
use crate::object_get::wants_checksum;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

impl<S: Store> Gateway<S> {
    /// Answers with a part of an object, as it was uploaded, or for HEAD only with what is
    /// known about it.
    pub(crate) async fn get_part(
        &self,
        bucket: &str,
        name: &str,
        number: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        if range_header(call.headers).is_some() {
            return Err(S3Error::new(Code::InvalidRequest, "A range of a part can't be read."));
        }
        loop {
            let object = self.store.object_head(bucket, name).await?;
            let found = number.parse().ok().and_then(|number| find(&object, number));
            let no_part = || S3Error::new(Code::InvalidPartNumber, "The object has no such part.");
            let (bytes, part) = found.ok_or_else(no_part)?;
            // One without bytes has no range
            let range = (!bytes.is_empty()).then(|| Range::Between(bytes.start, bytes.end - 1));
            let (mut answer, size) = describe(&object, range, call)?;
            if size.is_none() {
                return Ok(answer);
            }
            let length = bytes.end - bytes.start;
            answer.headers_mut().insert(CONTENT_LENGTH, length.into());
            if let Some(part) = part {
                write_part(&object, part, call, answer.headers_mut());
            }
            if call.method == Method::HEAD || range.is_none() {
                return Ok(answer);
            }
            match self.store.object_reader(bucket, name, range).await {
                Ok(reader) if *reader.object() == object => {
                    *answer.body_mut() = Body::from_reader(reader, length);
                    return Ok(answer);
                }
                // It was replaced meanwhile
                Ok(_) | Err(StoreError::OutsideRange) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
}

/// Finds the bytes of a part, and what is known about it. An object that was written at
/// once is its only part.
fn find(object: &Object, number: u32) -> Option<(std::ops::Range<u64>, Option<&ObjectPart>)> {
    if object.parts.is_empty() {
        return (number == 1).then_some((0..object.size, None));
    }
    let mut start = 0;
    for part in &object.parts {
        if part.number == number {
            return Some((start..start + part.size, Some(part)));
        }
        start += part.size;
    }
    None
}

/// Tells how many parts there are, and the checksum of this one.
fn write_part(object: &Object, part: &ObjectPart, call: &Call<'_>, headers: &mut HeaderMap) {
    headers.insert("x-amz-mp-parts-count", object.parts.len().into());
    let sum = |checksum: &Option<String>| checksum.as_deref().and_then(Sum::parse);
    if wants_checksum(call)
        && let (Some(whole), Some(sum)) = (sum(&object.checksum), sum(&part.checksum))
    {
        sum.write(headers);
        // The type is always that of the object
        headers.insert("x-amz-checksum-type", HeaderValue::from_static(whole.kind()));
    }
}

#[cfg(test)]
#[path = "tests/part_get.rs"]
mod tests;
