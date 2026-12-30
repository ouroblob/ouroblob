use std::collections::BTreeMap;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::ACCEPT_RANGES;
use hyper::header::CONTENT_TYPE;
use hyper::header::ETAG;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use hyper::header::LAST_MODIFIED;
use md5::Digest;
use md5::Md5;

use crate::Condition;
use crate::Object;
use crate::ObjectReader;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::Writer;
use crate::WriterOptions;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::checksum::Sum;
use crate::conditions;
use crate::conditions::Verdict;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::encoding::hex;
use crate::encoding::iso8601;
use crate::gateway;
use crate::gateway::Address;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::method_not_allowed;
use crate::object_read;
use crate::object_read::parse_range;
use crate::payload::Digests;
use crate::payload::Payload;
use crate::xml::Xml;

/// The most that one request can write.
pub(crate) const MAX_PUT: u64 = 5 << 30;

impl<S: Store> Gateway<S> {
    /// Answers a request that is about an object.
    pub(crate) async fn object_call(
        &self,
        bucket: &str,
        name: &str,
        call: Call<'_>,
    ) -> Result<Answer, S3Error> {
        if let Some(id) = call.query.get("uploadId") {
            let upload = Upload { bucket: bucket.to_owned(), name: name.to_owned(), id: id.to_owned() };
            return self.upload_call(&upload, call).await;
        }
        if *call.method == Method::POST && call.query.has("uploads") {
            return self.create_upload(bucket, name, &call).await;
        }
        if *call.method == Method::GET
            && let Some(setting) = object_read::find_object_setting(call.query)
        {
            return self.get_object_setting(bucket, name, setting, &call).await;
        }
        if [Method::GET, Method::HEAD].contains(call.method) {
            return self.get_object(bucket, name, &call).await;
        }
        if *call.method == Method::PUT && call.query.has("acl") {
            gateway::check_version(call.query)?;
            self.store.object_head(bucket, name).await?;
            return gateway::put_access_control(call.headers);
        }
        gateway::check_query(call.query)?;
        match *call.method {
            Method::PUT if call.headers.contains_key(COPY_SOURCE) => {
                self.copy_object(bucket, name, &call).await
            }
            Method::PUT => self.put_object(bucket, name, call).await,
            Method::DELETE => self.delete_object(bucket, name, &call).await,
            _ => Err(method_not_allowed()),
        }
    }

    async fn put_object(&self, bucket: &str, name: &str, call: Call<'_>) -> Result<Answer, S3Error> {
        gateway::check_headers(call.headers)?;
        let mut options = writer_options(call.headers)?;
        options.condition = write_condition(call.headers)?;
        check_size(call.payload.size())?;
        let writer = self.store.object_writer(bucket, name, options).await?;
        let (Object { etag, .. }, digests) = receive(call.payload, writer).await?;
        let mut answer = answer::empty(StatusCode::OK);
        write_etag(&etag, answer.headers_mut());
        write_checksum(digests, answer.headers_mut());
        Ok(answer)
    }

    async fn delete_object(&self, bucket: &str, name: &str, call: &Call<'_>) -> Result<Answer, S3Error> {
        let unknown = ["x-amz-if-match-last-modified-time", "x-amz-if-match-size"];
        if unknown.iter().any(|condition| call.headers.contains_key(*condition)) {
            return Err(S3Error::not_implemented("This condition of a delete"));
        }
        let etag = call.headers.get("if-match").map(|etag| etag.to_str().unwrap_or_default());
        self.delete_if(bucket, name, etag).await?;
        Ok(answer::empty(StatusCode::NO_CONTENT))
    }

    /// Deletes an object, but only if it is there with this etag, if the client gives one. It
    /// can also be a `*` for any.
    pub(crate) async fn delete_if(
        &self,
        bucket: &str,
        name: &str,
        etag: Option<&str>,
    ) -> Result<(), S3Error> {
        if etag == Some("*") {
            self.store.object_head(bucket, name).await?;
        }
        let etag = etag.filter(|etag| *etag != "*").map(|etag| etag.trim_matches('"'));
        Ok(self.store.object_delete(bucket, name, etag).await?)
    }
}

/// Fails if one request can't write that much.
pub(crate) fn check_size(size: u64) -> Result<(), S3Error> {
    if size > MAX_PUT {
        return Err(S3Error::new(Code::EntityTooLarge, "The data is larger than 5 GiB."));
    }
    Ok(())
}

/// Writes the body of a request, and makes the etag of it. If the body isn't right,
/// nothing is left.
pub(crate) async fn receive<W: Writer>(
    mut payload: Payload<'_>,
    mut writer: W,
) -> Result<(W::Written, Digests), S3Error> {
    while let Some(data) = payload.read().await? {
        writer.write(data).await?;
    }
    let digests = payload.finish()?;
    let checksum = digests.checksum.as_ref().map(ToString::to_string);
    Ok((writer.close(hex(digests.md5), checksum).await?, digests))
}

/// Sends the checksum back that the client has sent.
pub(crate) fn write_checksum(digests: Digests, headers: &mut HeaderMap) {
    if let Some(sum) = digests.checksum {
        sum.write(headers);
    }
}

/// The header that has the object to copy.
pub(crate) const COPY_SOURCE: &str = "x-amz-copy-source";

impl<S: Store> Gateway<S> {
    /// Makes an object from the data of another one.
    pub(crate) async fn copy_object(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        gateway::check_headers(call.headers)?;
        let (source_bucket, source_name) = source(call.headers)?;
        let replaces = match first_text(call.headers, "x-amz-metadata-directive") {
            None | Some("COPY") => false,
            Some("REPLACE") => true,
            Some(_) => return Err(S3Error::invalid_argument("The metadata directive is COPY or REPLACE.")),
        };
        if !replaces && (bucket, name) == (&source_bucket, &source_name) {
            let message = "An object can only be copied to itself with other metadata.";
            return Err(S3Error::new(Code::InvalidRequest, message));
        }
        let reader = self.open_source(&source_bucket, &source_name, None, call.headers).await?;
        let mut options = writer_options(call.headers)?;
        if !replaces {
            let Object { headers, metadata, .. } = reader.object();
            (options.headers, options.metadata) = (headers.clone(), metadata.clone());
        }
        options.condition = write_condition(call.headers)?;
        let algorithm = algorithm(call.headers, reader.object())?;
        let writer = self.store.object_writer(bucket, name, options).await?;
        let work = async move {
            let (Object { etag, modified, .. }, sum) = copy(reader, writer, algorithm).await?;
            Ok(Xml::document("CopyObjectResult", |xml| {
                xml.text("LastModified", iso8601(modified));
                xml.text("ETag", format_args!("\"{etag}\""));
                if let Some(sum) = &sum {
                    sum.write_xml(xml);
                }
            }))
        };
        answer::when_done(work, call.path, call.request_id).await
    }

    /// Makes a part of an upload from the data of an object, or of a range of it.
    pub(crate) async fn copy_part(
        &self,
        upload: &Upload,
        number: u32,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        let (bucket, name) = source(call.headers)?;
        let range = match first_text(call.headers, "x-amz-copy-source-range") {
            None => None,
            Some(range) => {
                let range = range.strip_prefix("bytes=").and_then(parse_range);
                let wrong =
                    || S3Error::invalid_argument("The range of the source must be such as bytes=0-9.");
                Some(range.filter(|range| matches!(range, Range::Between(..))).ok_or_else(wrong)?)
            }
        };
        let reader = self.open_source(&bucket, &name, range, call.headers).await?;
        if let Some(Range::Between(_, last)) = range
            && last >= reader.object().size
        {
            return Err(StoreError::OutsideRange.into());
        }
        let algorithm = algorithm(call.headers, reader.object())?;
        let writer = self.store.upload_writer(upload, number).await?;
        let work = async move {
            let (part, sum) = copy(reader, writer, algorithm).await?;
            Ok(Xml::document("CopyPartResult", |xml| {
                xml.text("LastModified", iso8601(part.modified));
                xml.text("ETag", format_args!("\"{}\"", part.etag));
                if let Some(sum) = &sum {
                    sum.write_value(xml);
                }
            }))
        };
        answer::when_done(work, call.path, call.request_id).await
    }

    /// Opens the object to copy, if its conditions allow that.
    async fn open_source(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
        headers: &HeaderMap,
    ) -> Result<S::ObjectReader, S3Error> {
        let reader = self.store.object_reader(bucket, name, range).await?;
        if conditions::check(headers, "x-amz-copy-source-", reader.object()) != Verdict::Read {
            return Err(StoreError::ConditionFailed.into());
        }
        let size = reader.object().size;
        if range
            .map_or(Some(0..size), |range| range.resolve(size))
            .is_some_and(|range| range.end - range.start > MAX_PUT)
        {
            return Err(S3Error::new(Code::InvalidRequest, "One request can't copy more than 5 GiB."));
        }
        Ok(reader)
    }
}

/// Copies the data, and returns what was written and its checksum, if there is an algorithm.
async fn copy<W: Writer>(
    mut reader: impl ObjectReader,
    mut writer: W,
    algorithm: Option<Algorithm>,
) -> Result<(W::Written, Option<Sum>), S3Error> {
    let mut hash = Md5::new();
    let mut checksum = algorithm.map(|algorithm| Checksum::new(algorithm, None));
    while let Some(data) = reader.read().await? {
        hash.update(&data);
        if let Some(checksum) = &mut checksum {
            checksum.update(&data);
        }
        writer.write(data).await?;
    }
    let sum = checksum.map(Checksum::finish);
    let written = writer.close(hex(hash.finalize()), sum.as_ref().map(ToString::to_string)).await?;
    Ok((written, sum))
}

/// Returns the algorithm that the client wants for the copy, or else that of the source.
fn algorithm(headers: &HeaderMap, source: &Object) -> Result<Option<Algorithm>, S3Error> {
    match first_text(headers, "x-amz-checksum-algorithm") {
        Some(name) => Algorithm::parse(name).map(Some),
        None => Ok(source.checksum.as_deref().and_then(Sum::parse).map(|sum| sum.algorithm)),
    }
}

/// Returns the bucket and the name of the object to copy.
fn source(headers: &HeaderMap) -> Result<(String, String), S3Error> {
    let wrong =
        || S3Error::invalid_argument("The copy source must be a bucket and a key, encoded as in a URL.");
    let source = first_text(headers, COPY_SOURCE).ok_or_else(wrong)?;
    let (source, version) = source.rsplit_once("?versionId=").unwrap_or((source, "null"));
    if version != "null" {
        return Err(S3Error::new(Code::NoSuchVersion, "The version does not exist."));
    }
    let source = decode_path(source).ok_or_else(wrong)?;
    let (bucket, name) = source.trim_start_matches('/').split_once('/').ok_or_else(wrong)?;
    match Address::new(bucket, name)? {
        Address::Object(bucket, name) => Ok((bucket.to_owned(), name.to_owned())),
        _ => Err(wrong()),
    }
}

fn first_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).map(|value| value.to_str().unwrap_or_default())
}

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

#[cfg(test)]
#[path = "tests/object_write.rs"]
mod tests;
