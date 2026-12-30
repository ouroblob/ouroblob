use hyper::HeaderMap;
use md5::Digest;
use md5::Md5;

use crate::Object;
use crate::ObjectReader;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::Writer;
use crate::address::Address;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::checksum::Sum;
use crate::conditions;
use crate::conditions::Verdict;
use crate::encoding::decode_path;
use crate::encoding::hex;
use crate::encoding::iso8601;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_get::parse_range;
use crate::object_headers;
use crate::objects::MAX_PUT;
use crate::unsupported;
use crate::xml::Xml;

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
        unsupported::check_headers(call.headers)?;
        let (source_bucket, source_name) = source(call.headers)?;
        let replaces = match text(call.headers, "x-amz-metadata-directive") {
            None | Some("COPY") => false,
            Some("REPLACE") => true,
            Some(_) => return Err(S3Error::invalid_argument("The metadata directive is COPY or REPLACE.")),
        };
        if !replaces && (bucket, name) == (&source_bucket, &source_name) {
            let message = "An object can only be copied to itself with other metadata.";
            return Err(S3Error::new(Code::InvalidRequest, message));
        }
        let reader = self.open_source(&source_bucket, &source_name, None, call.headers).await?;
        let mut options = object_headers::writer_options(call.headers)?;
        if !replaces {
            let Object { headers, metadata, .. } = reader.object();
            (options.headers, options.metadata) = (headers.clone(), metadata.clone());
        }
        options.condition = object_headers::write_condition(call.headers)?;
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
        let range = match text(call.headers, "x-amz-copy-source-range") {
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
    match text(headers, "x-amz-checksum-algorithm") {
        Some(name) => Algorithm::parse(name).map(Some),
        None => Ok(source.checksum.as_deref().and_then(Sum::parse).map(|sum| sum.algorithm)),
    }
}

/// Returns the bucket and the name of the object to copy.
fn source(headers: &HeaderMap) -> Result<(String, String), S3Error> {
    let wrong =
        || S3Error::invalid_argument("The copy source must be a bucket and a key, encoded as in a URL.");
    let source = text(headers, COPY_SOURCE).ok_or_else(wrong)?;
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

fn text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).map(|value| value.to_str().unwrap_or_default())
}

#[cfg(test)]
#[path = "tests/copy.rs"]
mod tests;
