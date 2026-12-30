use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::ACCEPT_RANGES;
use hyper::header::CONTENT_LENGTH;
use hyper::header::CONTENT_RANGE;
use hyper::header::CONTENT_TYPE;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use hyper::header::LAST_MODIFIED;
use hyper::header::RANGE;

use crate::Object;
use crate::ObjectReader;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Body;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::buckets::access_control;
use crate::checksum::Sum;
use crate::gateway;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_write::KEPT;
use crate::object_write::METADATA_PREFIX;
use crate::object_write::write_etag;
use crate::xml::Xml;

/// The type of an object whose writer gave none.
const DEFAULT_TYPE: &str = "binary/octet-stream";

impl<S: Store> Gateway<S> {
    /// Answers with an object or a range of it, or for HEAD only with what is known
    /// about it.
    pub(crate) async fn get_object(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        gateway::check_version(call.query)?;
        if let Some(number) = call.query.get("partNumber") {
            return self.get_part(bucket, name, number, call).await;
        }
        let head = async || self.store.object_head(bucket, name).await;
        let mut range = range_header(call.headers);
        if range.is_some()
            && call.headers.contains_key("if-range")
            && !allows_range(call.headers, &head().await?)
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
    match check_conditions(call.headers, "", object) {
        Verdict::Failed => return Err(StoreError::ConditionFailed.into()),
        Verdict::NotModified => {
            let mut answer = answer::empty(StatusCode::NOT_MODIFIED);
            write_version(object, answer.headers_mut());
            return Ok((answer, None));
        }
        Verdict::Read => {}
    }
    let mut answer = answer::empty(StatusCode::OK);
    // What was stored with it. The query can replace some headers
    let headers = answer.headers_mut();
    headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    write_version(object, headers);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(DEFAULT_TYPE));
    let mut insert = |name: &str, value: &str| {
        let wrong = || S3Error::invalid_argument(format!("The value of {name} can't be a header."));
        let name = HeaderName::try_from(name).map_err(|_| wrong())?;
        headers.insert(name, HeaderValue::from_bytes(value.as_bytes()).map_err(|_| wrong())?);
        Ok::<_, S3Error>(())
    };
    for (name, value) in &object.headers {
        insert(name, value)?;
    }
    for (name, value) in &object.metadata {
        insert(&format!("{METADATA_PREFIX}{name}"), value)?;
    }
    for name in KEPT {
        if let Some(value) = call.query.get(&format!("response-{name}")) {
            insert(name, value)?;
        }
    }
    if !object.tags.is_empty() {
        headers.insert("x-amz-tagging-count", object.tags.len().into());
    }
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

/// Tells which version of an object it is.
pub(crate) fn write_version(object: &Object, headers: &mut HeaderMap) {
    write_etag(&object.etag, headers);
    headers.insert(LAST_MODIFIED, http_date(object.modified));
}

pub(crate) fn http_date(time: SystemTime) -> HeaderValue {
    HeaderValue::try_from(httpdate::fmt_http_date(time)).expect("a date has only plain characters")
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

            // Where it is. An object that was written at once is its only part
            let whole = object.parts.is_empty().then_some((1, 0..object.size, None));
            let mut end = 0;
            let mut parts = whole.into_iter().chain(object.parts.iter().map(|part| {
                let start = end;
                end += part.size;
                (part.number, start..end, Some(part))
            }));
            let number = number.parse::<u32>().ok();
            let no_part = || S3Error::new(Code::InvalidPartNumber, "The object has no such part.");
            let (_, bytes, part) = parts.find(|(found, ..)| Some(*found) == number).ok_or_else(no_part)?;
            drop(parts);

            // One without bytes has no range
            let range = (!bytes.is_empty()).then(|| Range::Between(bytes.start, bytes.end - 1));
            let (mut answer, size) = describe(&object, range, call)?;
            if size.is_none() {
                return Ok(answer);
            }
            let length = bytes.end - bytes.start;
            let headers = answer.headers_mut();
            headers.insert(CONTENT_LENGTH, length.into());
            if let Some(part) = part {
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

/// The query parameters that ask for something of an object, but not for its data.
pub(crate) const SETTINGS: [&str; 8] =
    ["acl", "attributes", "legal-hold", "restore", "retention", "select", "tagging", "torrent"];

/// The most parts of an object in one answer.
const MAX_PARTS: u32 = 1000;

impl<S: Store> Gateway<S> {
    /// Says what is known about an object, or what S3 says of one that has no such setting.
    pub(crate) async fn get_object_setting(
        &self,
        bucket: &str,
        name: &str,
        setting: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        gateway::check_version(call.query)?;
        let object = self.store.object_head(bucket, name).await?;
        match setting {
            "acl" => Ok(answer::xml(access_control())),
            "tagging" => Ok(answer::xml(Xml::document("Tagging", |xml| {
                xml.element("TagSet", |xml| {
                    for (key, value) in &object.tags {
                        xml.element("Tag", |xml| {
                            xml.text("Key", key);
                            xml.text("Value", value);
                        });
                    }
                });
            }))),
            "attributes" => {
                let wanted = call.headers.get_all("x-amz-object-attributes").iter();
                let wanted = wanted.filter_map(|names| names.to_str().ok()).collect::<Vec<_>>().join(",");
                let is_wanted = |name| wanted.split(',').any(|found| found.trim() == name);
                // Which of the parts
                let number = |name: &str, default: u32| {
                    let Some(number) = call.headers.get(name) else { return Ok(default) };
                    let wrong =
                        || S3Error::invalid_argument(format!("{name} must be a number, and not negative."));
                    number.to_str().ok().and_then(|number| number.parse().ok()).ok_or_else(wrong)
                };
                let limit = number("x-amz-max-parts", MAX_PARTS)?.min(MAX_PARTS) as usize;
                let after = number("x-amz-part-number-marker", 0)?;
                let mut left = object.parts.iter().filter(|part| part.number > after).peekable();
                let page: Vec<_> = left.by_ref().take(limit).collect();
                let mut answer = answer::xml(Xml::document("GetObjectAttributesResponse", |xml| {
                    if is_wanted("ETag") {
                        xml.text("ETag", &object.etag);
                    }
                    if is_wanted("Checksum")
                        && let Some(sum) = object.checksum.as_deref().and_then(Sum::parse)
                    {
                        xml.element("Checksum", |xml| sum.write_xml(xml));
                    }
                    if is_wanted("ObjectParts") && !object.parts.is_empty() {
                        xml.element("ObjectParts", |xml| {
                            xml.text("PartsCount", object.parts.len());
                            xml.text("PartNumberMarker", after);
                            xml.text("MaxParts", limit);
                            xml.text("IsTruncated", left.peek().is_some());
                            if let Some(last) = page.last() {
                                xml.text("NextPartNumberMarker", last.number);
                            }
                            for part in &page {
                                xml.element("Part", |xml| {
                                    xml.text("PartNumber", part.number);
                                    xml.text("Size", part.size);
                                    if let Some(sum) = part.checksum.as_deref().and_then(Sum::parse) {
                                        sum.write_value(xml);
                                    }
                                });
                            }
                        });
                    }
                    if is_wanted("StorageClass") {
                        xml.text("StorageClass", "STANDARD");
                    }
                    if is_wanted("ObjectSize") {
                        xml.text("ObjectSize", object.size);
                    }
                }));
                answer.headers_mut().insert(LAST_MODIFIED, http_date(object.modified));
                Ok(answer)
            }
            "legal-hold" | "retention" => {
                Err(S3Error::new(Code::InvalidRequest, "The bucket has no object lock configuration."))
            }
            _ => Err(S3Error::not_implemented(&format!("The query parameter {setting}"))),
        }
    }
}

/// What the conditions of a request to read an object say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Read,
    /// The client has it already.
    NotModified,
    Failed,
}

/// Compares an object with the conditions in headers. Those start with `prefix`, such as
/// for the source of a copy.
pub(crate) fn check_conditions(headers: &HeaderMap, prefix: &str, object: &Object) -> Verdict {
    let get = |name: &str| headers.get(format!("{prefix}{name}")).and_then(|value| value.to_str().ok());
    // A date that can't be read counts for nothing
    let is_modified_since = |name| {
        let date = httpdate::parse_http_date(get(name)?).ok()?;
        // The object has parts of a second, and the date has none
        Some(seconds(object.modified) > seconds(date))
    };
    // What an etag says is more exact than a date
    let is_unwanted = match get("if-match") {
        Some(etags) => !matches(etags, &object.etag),
        None => is_modified_since("if-unmodified-since") == Some(true),
    };
    if is_unwanted {
        return Verdict::Failed;
    }
    let is_known = match get("if-none-match") {
        Some(etags) => matches(etags, &object.etag),
        None => is_modified_since("if-modified-since") == Some(false),
    };
    if is_known { Verdict::NotModified } else { Verdict::Read }
}

/// Whether a range may be read, as the client has another part of the same object. If
/// not, it gets the whole object.
pub(crate) fn allows_range(headers: &HeaderMap, object: &Object) -> bool {
    let Some(state) = headers.get("if-range").and_then(|value| value.to_str().ok()) else { return true };
    match httpdate::parse_http_date(state) {
        Ok(date) => seconds(object.modified) == seconds(date),
        Err(_) => matches(state, &object.etag),
    }
}

/// Whether an etag is in a list of them.
fn matches(etags: &str, etag: &str) -> bool {
    etags
        .split(',')
        .map(str::trim)
        .any(|found| found == "*" || found.strip_prefix("W/").unwrap_or(found).trim_matches('"') == etag)
}

fn seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

#[cfg(test)]
#[path = "tests/object_read.rs"]
mod tests;
