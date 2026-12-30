use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::HOST;
use hyper::header::HeaderValue;
use md5::Digest;
use md5::Md5;

use crate::Object;
use crate::Part;
use crate::PartId;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::buckets::parse_limit;
use crate::buckets::write_who;
use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::checksum::Sum;
use crate::encoding::Query;
use crate::encoding::hex;
use crate::encoding::iso8601;
use crate::encoding::unhex;
use crate::gateway;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::method_not_allowed;
use crate::object_write;
use crate::object_write::COPY_SOURCE;
use crate::object_write::check_size;
use crate::object_write::receive;
use crate::object_write::write_checksum;
use crate::xml;
use crate::xml::CompleteMultipartUpload;
use crate::xml::CompletedPart;
use crate::xml::Xml;
use crate::xml::malformed;

/// The highest number of a part.
const MAX_PART: u32 = 10_000;
/// The least bytes of each part but the last one.
const MIN_PART: u64 = 5 << 20;

impl<S: Store> Gateway<S> {
    pub(crate) async fn create_upload(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        gateway::check_headers(call.headers)?;
        let options = object_write::writer_options(call.headers)?;
        let algorithm = call.headers.get("x-amz-checksum-algorithm");
        let algorithm =
            algorithm.map(|name| Algorithm::parse(name.to_str().unwrap_or_default())).transpose()?;
        let kind = call.headers.get("x-amz-checksum-type").map(|kind| kind.to_str().unwrap_or_default());
        is_composite(kind, algorithm)?;
        let id = self.store.upload_create(bucket, name, options).await?;
        let mut answer = answer::xml(Xml::document("InitiateMultipartUploadResult", |xml| {
            xml.text("Bucket", bucket);
            xml.text("Key", name);
            xml.text("UploadId", id);
        }));
        if let Some(algorithm) = algorithm {
            let name = HeaderValue::from_static(algorithm.name());
            answer.headers_mut().insert("x-amz-checksum-algorithm", name);
        }
        Ok(answer)
    }

    /// Answers a request that is about an upload.
    pub(crate) async fn upload_call(&self, upload: &Upload, call: Call<'_>) -> Result<Answer, S3Error> {
        match *call.method {
            Method::GET => self.list_parts(upload, call.query).await,
            Method::PUT => self.upload_part(upload, call).await,
            Method::POST => self.complete_upload(upload, call).await,
            Method::DELETE => {
                self.store.upload_abort(upload).await?;
                Ok(answer::empty(StatusCode::NO_CONTENT))
            }
            _ => Err(method_not_allowed()),
        }
    }

    /// Lists the parts of an upload.
    async fn list_parts(&self, upload: &Upload, query: &Query) -> Result<Answer, S3Error> {
        let limit = parse_limit(query, "max-parts")?;
        let marker = query.get("part-number-marker").unwrap_or("0");
        let wrong = |_| S3Error::invalid_argument("The part-number-marker must be a number.");
        let after = marker.parse().map_err(wrong)?;
        let list = self.store.part_list(upload, after, limit).await?;
        let sum = |part: &Part| part.checksum.as_deref().and_then(Sum::parse);
        let next = list.parts.last().filter(|_| list.more);
        Ok(answer::xml(Xml::document("ListPartsResult", |xml| {
            xml.text("Bucket", &upload.bucket);
            xml.text("Key", &upload.name);
            xml.text("UploadId", &upload.id);
            write_who(xml);
            if let Some(sum) = list.parts.first().and_then(sum) {
                xml.text("ChecksumAlgorithm", sum.algorithm.name());
            }
            xml.text("PartNumberMarker", after);
            xml.text("MaxParts", limit);
            xml.text("IsTruncated", next.is_some());
            if let Some(next) = next {
                xml.text("NextPartNumberMarker", next.number);
            }
            for part in &list.parts {
                xml.element("Part", |xml| {
                    xml.text("PartNumber", part.number);
                    xml.text("LastModified", iso8601(part.modified));
                    xml.text("ETag", format_args!("\"{}\"", part.etag));
                    xml.text("Size", part.size);
                    if let Some(sum) = sum(part) {
                        sum.write_value(xml);
                    }
                });
            }
        })))
    }

    async fn upload_part(&self, upload: &Upload, call: Call<'_>) -> Result<Answer, S3Error> {
        gateway::check_headers(call.headers)?;
        let number = call.query.get("partNumber").and_then(|number| number.parse().ok());
        let wrong = || S3Error::invalid_argument("The partNumber must be from 1 to 10000.");
        let number = number.filter(|number| (1..=MAX_PART).contains(number)).ok_or_else(wrong)?;
        if call.headers.contains_key(COPY_SOURCE) {
            return self.copy_part(upload, number, &call).await;
        }
        check_size(call.payload.size())?;
        let writer = self.store.upload_writer(upload, number).await?;
        let (Part { etag, .. }, digests) = receive(call.payload, writer).await?;
        let mut answer = answer::empty(StatusCode::OK);
        object_write::write_etag(&etag, answer.headers_mut());
        write_checksum(digests, answer.headers_mut());
        Ok(answer)
    }

    async fn complete_upload(&self, upload: &Upload, call: Call<'_>) -> Result<Answer, S3Error> {
        // The checksum in the headers is that of the object
        let CompleteMultipartUpload { parts: completed } = xml::read(call.payload.without_checksum()).await?;
        let trim = |part: &CompletedPart| PartId {
            number: part.part_number,
            etag: part.etag.trim_matches('"').to_ascii_lowercase(),
        };
        let parts: Vec<_> = completed.iter().map(trim).collect();
        if parts.is_empty() {
            return Err(malformed("An object needs at least one part."));
        }
        if !parts.is_sorted_by(|first, second| first.number < second.number) {
            return Err(S3Error::new(
                Code::InvalidPartOrder,
                "The parts must be in the order of their numbers.",
            ));
        }
        let object = match self.make_object(upload, &completed, &parts, call.headers).await {
            Err(error) if error.code == Code::NoSuchUpload => {
                self.object_of_parts(upload, &parts).await.ok_or(error)?
            }
            made => made?,
        };
        let host = call.headers.get(HOST).and_then(|host| host.to_str().ok()).unwrap_or_default();
        Ok(answer::xml(Xml::document("CompleteMultipartUploadResult", |xml| {
            xml.text("Location", format_args!("http://{host}{}", call.path));
            xml.text("Bucket", &upload.bucket);
            xml.text("Key", &upload.name);
            xml.text("ETag", format_args!("\"{}\"", object.etag));
            if let Some(sum) = object.checksum.as_deref().and_then(Sum::parse) {
                sum.write_xml(xml);
            }
        })))
    }

    /// Returns the object if it is there already and made of the same parts: the client may
    /// not have heard that, and asks again.
    async fn object_of_parts(&self, upload: &Upload, parts: &[PartId]) -> Option<Object> {
        let object = self.store.object_head(&upload.bucket, &upload.name).await.ok()?;
        (Some(&object.etag) == etag_of_parts(parts).as_ref()).then_some(object)
    }

    /// Makes the object from the parts, if everything that the client says is true.
    async fn make_object(
        &self,
        upload: &Upload,
        completed: &[CompletedPart],
        parts: &[PartId],
        headers: &HeaderMap,
    ) -> Result<Object, S3Error> {
        let condition = object_write::write_condition(headers)?;
        let found = self.find_parts(upload, parts).await?;
        completed.iter().zip(&found).try_for_each(|(completed, part)| check_part(completed, part))?;
        let checksum = of_object(headers, &found)?.as_ref().map(ToString::to_string);
        let size: u64 = found.iter().map(|part| part.size).sum();
        if let Some(expected) = headers.get("x-amz-mp-object-size")
            && expected.as_bytes() != size.to_string().as_bytes()
        {
            return Err(S3Error::new(
                Code::InvalidRequest,
                "The parts have another size than the request says.",
            ));
        }
        let etag = etag_of_parts(parts).ok_or(StoreError::NoPart)?;
        Ok(self.store.upload_complete(upload, parts, etag, checksum, condition).await?)
    }

    /// Returns the parts, which must all be there and be large enough.
    async fn find_parts(&self, upload: &Upload, parts: &[PartId]) -> Result<Vec<Part>, S3Error> {
        let found = self.store.upload_parts(upload, parts).await?;
        let (_, all_but_last) = found.split_last().ok_or(StoreError::NoPart)?;
        if let Some(small) = all_but_last.iter().find(|part| part.size < MIN_PART) {
            let message = format!("Part {} has less than 5 MiB, and is not the last one.", small.number);
            return Err(S3Error::new(Code::EntityTooSmall, message));
        }
        Ok(found)
    }
}

/// Makes the etag of an object from those of its parts: the hash of their hashes, and
/// how many they are.
fn etag_of_parts(parts: &[PartId]) -> Option<String> {
    let mut hash = Md5::new();
    for part in parts {
        hash.update(unhex::<16>(&part.etag)?);
    }
    Some(format!("{}-{}", hex(hash.finalize()), parts.len()))
}

/// Checks that a part has the checksums that the client says.
pub(crate) fn check_part(completed: &CompletedPart, part: &Part) -> Result<(), S3Error> {
    let stored = part.checksum.as_deref().and_then(Sum::parse);
    if completed.sums().all(|sum| stored.as_ref() == Some(&sum)) {
        return Ok(());
    }
    Err(StoreError::NoPart.into())
}

/// Makes the checksum of an object from those of its parts, and compares it with the one
/// that the client gives in the headers. There is none if some part has none.
pub(crate) fn of_object(headers: &HeaderMap, parts: &[Part]) -> Result<Option<Sum>, S3Error> {
    let expected = Checksum::in_headers(headers)?;
    let sums = parts.iter().map(|part| Some((part.checksum.as_deref().and_then(Sum::parse)?, part.size)));
    let sums: Vec<_> = sums.collect::<Option<_>>().unwrap_or_default();
    let algorithm = sums.first().map(|(sum, _)| sum.algorithm);
    let kind = headers.get("x-amz-checksum-type").map(|kind| kind.to_str().unwrap_or_default());
    let is_composite = match (kind, &expected) {
        (None, Some(sum)) if sum.kind() == "COMPOSITE" => true,
        _ => is_composite(kind, algorithm)?,
    };
    let sum = Sum::of_parts(&sums, is_composite);
    let Some(expected) = expected else { return Ok(sum) };
    let Some(sum) = sum.filter(|sum| sum.algorithm == expected.algorithm) else {
        let message = "The parts don't have the checksum that the object should have.";
        return Err(S3Error::new(Code::InvalidRequest, message));
    };
    // Some clients leave out the number of parts
    if expected.value != sum.value && Some(expected.value.as_str()) != sum.value.split('-').next() {
        let message = format!("The {} does not match the one of the parts.", sum.algorithm.name());
        return Err(S3Error::new(Code::BadDigest, message));
    }
    Ok(Some(sum))
}

/// Whether the checksum of an object is made of those of its parts, and not of all the
/// data. `kind` is what the client wants. CRCs can be both, but for one.
pub(crate) fn is_composite(kind: Option<&str>, algorithm: Option<Algorithm>) -> Result<bool, S3Error> {
    let is_crc = algorithm.is_some_and(|algorithm| algorithm.crc().is_some());
    match kind {
        None => Ok(!is_crc),
        Some("FULL_OBJECT") if is_crc || algorithm.is_none() => Ok(false),
        Some("COMPOSITE") if algorithm != Some(Algorithm::Crc64Nvme) => Ok(true),
        _ => Err(S3Error::new(Code::InvalidRequest, "This checksum can't be of this type.")),
    }
}

#[cfg(test)]
#[path = "tests/uploads.rs"]
mod tests;
