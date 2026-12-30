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
use crate::checksum::Algorithm;
use crate::copy::COPY_SOURCE;
use crate::encoding::hex;
use crate::encoding::unhex;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::method_not_allowed;
use crate::object_headers;
use crate::objects::check_size;
use crate::objects::receive;
use crate::objects::write_checksum;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::sum::Sum;
use crate::unsupported;
use crate::upload_sum;
use crate::xml::Xml;
use crate::xml_request;
use crate::xml_request::CompleteMultipartUpload;
use crate::xml_request::CompletedPart;
use crate::xml_request::malformed;

/// The highest number of a part.
const MAX_PART: u32 = 10_000;
/// The least bytes of each part but the last one.
const MIN_PART: u64 = 5 << 20;
/// How many parts are asked for at once.
const PARTS_AT_ONCE: usize = 1000;

impl<S: Store> Gateway<S> {
    pub(crate) async fn create_upload(
        &self,
        bucket: &str,
        name: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        unsupported::check_headers(call.headers)?;
        let options = object_headers::writer_options(call.headers)?;
        let algorithm = call.headers.get("x-amz-checksum-algorithm");
        let algorithm =
            algorithm.map(|name| Algorithm::parse(name.to_str().unwrap_or_default())).transpose()?;
        let kind = call.headers.get("x-amz-checksum-type").map(|kind| kind.to_str().unwrap_or_default());
        upload_sum::is_composite(kind, algorithm)?;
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

    async fn upload_part(&self, upload: &Upload, call: Call<'_>) -> Result<Answer, S3Error> {
        unsupported::check_headers(call.headers)?;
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
        object_headers::write_etag(&etag, answer.headers_mut());
        write_checksum(digests, answer.headers_mut());
        Ok(answer)
    }

    async fn complete_upload(&self, upload: &Upload, call: Call<'_>) -> Result<Answer, S3Error> {
        // The checksum in the headers is that of the object
        let CompleteMultipartUpload { parts: completed } =
            xml_request::read(call.payload.without_checksum()).await?;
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
        let condition = object_headers::write_condition(headers)?;
        let found = self.find_parts(upload, parts).await?;
        completed
            .iter()
            .zip(&found)
            .try_for_each(|(completed, part)| upload_sum::check_part(completed, part))?;
        let checksum = upload_sum::of_object(headers, &found)?.as_ref().map(ToString::to_string);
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
        let mut found = Vec::new();
        let mut wanted = parts.iter().peekable();
        let mut after = 0;
        loop {
            let page = self.store.part_list(upload, after, PARTS_AT_ONCE).await?;
            let last = page.parts.last().map(|part| part.number);
            for part in page.parts {
                if wanted.next_if(|id| id.number == part.number && id.etag == part.etag).is_some() {
                    if part.size < MIN_PART && wanted.peek().is_some() {
                        let message =
                            format!("Part {} has less than 5 MiB, and is not the last one.", part.number);
                        return Err(S3Error::new(Code::EntityTooSmall, message));
                    }
                    found.push(part);
                }
            }
            match last {
                Some(last) if page.more => after = last,
                _ if wanted.peek().is_none() => return Ok(found),
                _ => return Err(StoreError::NoPart.into()),
            }
        }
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

#[cfg(test)]
#[path = "tests/uploads.rs"]
mod tests;
