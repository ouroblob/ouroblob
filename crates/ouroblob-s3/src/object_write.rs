use std::collections::BTreeMap;

use hyper::HeaderMap;
use hyper::StatusCode;
use hyper::header::ETAG;
use hyper::header::HeaderValue;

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
use crate::body_hash::BodyHash;
use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::checksum::Sum;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::encoding::hex;
use crate::encoding::iso8601;
use crate::gateway;
use crate::gateway::Address;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_read;
use crate::object_read::Verdict;
use crate::object_read::parse_range;
use crate::payload::Digests;
use crate::payload::Payload;
use crate::xml::Xml;

/// The most that one request can write.
pub(crate) const MAX_PUT: u64 = 5 << 30;

impl<S: Store> Gateway<S> {
    pub(crate) async fn put_object(
        &self,
        bucket: &str,
        name: &str,
        call: Call<'_>,
    ) -> Result<Answer, S3Error> {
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

    pub(crate) async fn delete_object(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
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
    let digests = payload.finish().await?;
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
        let keeps_tags = match first_text(call.headers, "x-amz-tagging-directive") {
            None | Some("COPY") => true,
            Some("REPLACE") => false,
            Some(_) => return Err(S3Error::invalid_argument("The tagging directive is COPY or REPLACE.")),
        };
        let reader = self.open_source(&source_bucket, &source_name, None, call.headers).await?;
        let mut options = writer_options(call.headers)?;
        if keeps_tags {
            options.tags = reader.object().tags.clone();
        }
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
        let is_met = |reader: &S::ObjectReader| {
            object_read::check_conditions(headers, "x-amz-copy-source-", reader.object()) == Verdict::Read
        };
        let mut reader = self.store.object_reader(bucket, name, range).await?;
        if !is_met(&reader) {
            // The object may be another one by now
            self.store.object_refresh(bucket, name).await?;
            reader = self.store.object_reader(bucket, name, range).await?;
            if !is_met(&reader) {
                return Err(StoreError::ConditionFailed.into());
            }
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
    let mut hash = BodyHash::default();
    let mut checksum = algorithm.map(|algorithm| Checksum::new(algorithm, None));
    while let Some(data) = reader.read().await? {
        hash.update(&data).await;
        if let Some(checksum) = &mut checksum {
            checksum.update(&data);
        }
        writer.write(data).await?;
    }
    let sum = checksum.map(Checksum::finish);
    let written = writer.close(hex(hash.finish().await), sum.as_ref().map(ToString::to_string)).await?;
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
pub(crate) fn source(headers: &HeaderMap) -> Result<(String, String), S3Error> {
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
pub(crate) const KEPT: [&str; 6] = [
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "content-type",
    "expires",
];
pub(crate) const METADATA_PREFIX: &str = "x-amz-meta-";
/// The most bytes that all names and values of the metadata have together.
const MAX_METADATA: usize = 2048;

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
    let tags = match text(headers, "x-amz-tagging")? {
        None => BTreeMap::new(),
        Some(tags) => {
            let wrong = || S3Error::invalid_argument("The header x-amz-tagging must be encoded as a query.");
            let tags = Query::parse(&tags).ok_or_else(wrong)?;
            check_tags(tags.iter().map(|(key, value)| (key.to_owned(), value.to_owned())))?
        }
    };
    Ok(WriterOptions { headers: kept, metadata, tags, condition: None })
}

/// The most tags of an object, and the most characters that a key and a value have.
const MAX_TAGS: usize = 10;
const MAX_TAG_KEY: usize = 128;
const MAX_TAG_VALUE: usize = 256;

/// Checks the tags that an object is about to get.
pub(crate) fn check_tags(
    tags: impl Iterator<Item = (String, String)>,
) -> Result<BTreeMap<String, String>, S3Error> {
    let wrong = |message: &'static str| S3Error::new(Code::InvalidTag, message);
    let is_plain = |text: &str| {
        text.chars().all(|character| {
            character.is_alphanumeric() || character.is_whitespace() || "+-=._:/@".contains(character)
        })
    };
    let mut checked = BTreeMap::new();
    for (key, value) in tags {
        if !(1..=MAX_TAG_KEY).contains(&key.chars().count()) || value.chars().count() > MAX_TAG_VALUE {
            return Err(wrong("The key of a tag has 1 to 128 characters, and its value up to 256."));
        }
        if !is_plain(&key) || !is_plain(&value) || key.starts_with("aws:") {
            return Err(wrong("A tag has a character that is not allowed, or a key that is reserved."));
        }
        if checked.insert(key, value).is_some() {
            return Err(wrong("Two tags can't have the same key."));
        }
    }
    if checked.len() > MAX_TAGS {
        return Err(wrong("An object can't have more than 10 tags."));
    }
    Ok(checked)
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

pub(crate) fn write_etag(etag: &str, headers: &mut HeaderMap) {
    if let Ok(etag) = HeaderValue::try_from(format!("\"{etag}\"")) {
        headers.insert(ETAG, etag);
    }
}

#[cfg(test)]
#[path = "tests/object_write.rs"]
mod tests;
