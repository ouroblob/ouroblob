use std::collections::BTreeMap;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::header::ACCEPT_RANGES;
use hyper::header::CONTENT_TYPE;
use hyper::header::ETAG;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use hyper::header::LAST_MODIFIED;

use crate::Condition;
use crate::Object;
use crate::WriterOptions;
use crate::encoding::Query;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// The headers that are stored with an object.
const KEPT: [&str; 6] = [
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "content-type",
    "expires",
];
const METADATA_PREFIX: &str = "x-amz-meta-";
/// The most bytes that all names and values of the metadata have together.
const MAX_METADATA: usize = 2048;
/// The type of an object whose writer gave none.
const DEFAULT_TYPE: &str = "binary/octet-stream";

/// Reads what to store with an object, without the condition.
pub(crate) fn writer_options(headers: &HeaderMap) -> Result<WriterOptions, S3Error> {
    let mut kept = BTreeMap::new();
    for name in KEPT {
        if let Some(value) = text(headers, name)? {
            kept.insert(name.to_owned(), value);
        }
    }
    // This says how the request is sent, and nothing about the object
    if let Some(encoding) = kept.remove("content-encoding") {
        let encodings = encoding.split(',').filter(|encoding| encoding.trim() != "aws-chunked");
        let encoding = encodings.collect::<Vec<_>>().join(",").trim().to_owned();
        if !encoding.is_empty() {
            kept.insert("content-encoding".to_owned(), encoding);
        }
    }
    let mut metadata = BTreeMap::new();
    let mut length = 0;
    for name in headers.keys() {
        if let Some(short) = name.as_str().strip_prefix(METADATA_PREFIX) {
            let value = text(headers, name.as_str())?.unwrap_or_default();
            length += short.len() + value.len();
            metadata.insert(short.to_owned(), value);
        }
    }
    if length > MAX_METADATA {
        return Err(S3Error::new(Code::MetadataTooLarge, "The metadata has more than 2 KB."));
    }
    Ok(WriterOptions { headers: kept, metadata, condition: None })
}

/// Reads what must be true of the object that is replaced.
pub(crate) fn write_condition(headers: &HeaderMap) -> Result<Option<Condition>, S3Error> {
    match (text(headers, "if-match")?, text(headers, "if-none-match")?) {
        (None, None) => Ok(None),
        (None, Some(etag)) if etag == "*" => Ok(Some(Condition::Absent)),
        (Some(etag), None) if etag != "*" => Ok(Some(Condition::Etag(etag.trim_matches('"').to_owned()))),
        _ => Err(S3Error::not_implemented("This condition of a write")),
    }
}

/// Returns all values of a header together.
fn text(headers: &HeaderMap, name: &str) -> Result<Option<String>, S3Error> {
    let values = headers.get_all(name).iter().map(|value| std::str::from_utf8(value.as_bytes()));
    let wrong = |_| S3Error::invalid_argument(format!("The header {name} is not UTF-8."));
    let values = values.collect::<Result<Vec<_>, _>>().map_err(wrong)?;
    Ok((!values.is_empty()).then(|| values.join(",")))
}

/// Tells about an object. The query can replace some headers.
pub(crate) fn write(object: &Object, query: &Query, headers: &mut HeaderMap) -> Result<(), S3Error> {
    headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    write_version(object, headers);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(DEFAULT_TYPE));
    for (name, value) in &object.headers {
        insert(headers, name, value)?;
    }
    for (name, value) in &object.metadata {
        insert(headers, &format!("{METADATA_PREFIX}{name}"), value)?;
    }
    for name in KEPT {
        if let Some(value) = query.get(&format!("response-{name}")) {
            insert(headers, name, value)?;
        }
    }
    Ok(())
}

/// Tells which version of an object it is.
pub(crate) fn write_version(object: &Object, headers: &mut HeaderMap) {
    write_etag(&object.etag, headers);
    headers.insert(LAST_MODIFIED, http_date(object.modified));
}

pub(crate) fn write_etag(etag: &str, headers: &mut HeaderMap) {
    if let Ok(etag) = HeaderValue::try_from(format!("\"{etag}\"")) {
        headers.insert(ETAG, etag);
    }
}

pub(crate) fn http_date(time: SystemTime) -> HeaderValue {
    HeaderValue::try_from(httpdate::fmt_http_date(time)).expect("a date has only plain characters")
}

fn insert(headers: &mut HeaderMap, name: &str, value: &str) -> Result<(), S3Error> {
    let wrong = || S3Error::invalid_argument(format!("The value of {name} can't be a header."));
    let name = HeaderName::try_from(name).map_err(|_| wrong())?;
    headers.insert(name, HeaderValue::from_bytes(value.as_bytes()).map_err(|_| wrong())?);
    Ok(())
}
