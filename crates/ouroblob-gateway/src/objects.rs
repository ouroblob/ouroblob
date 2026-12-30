use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;

use crate::Object;
use crate::Store;
use crate::Upload;
use crate::Writer;
use crate::answer;
use crate::answer::Answer;
use crate::copy::COPY_SOURCE;
use crate::encoding::hex;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::method_not_allowed;
use crate::object_headers;
use crate::object_settings;
use crate::payload::Digests;
use crate::payload::Payload;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::unsupported;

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
            && let Some(setting) = object_settings::find(call.query)
        {
            return self.get_object_setting(bucket, name, setting, &call).await;
        }
        if [Method::GET, Method::HEAD].contains(call.method) {
            return self.get_object(bucket, name, &call).await;
        }
        if *call.method == Method::PUT && call.query.has("acl") {
            unsupported::check_version(call.query)?;
            self.store.object_head(bucket, name).await?;
            return unsupported::put_access_control(call.headers);
        }
        unsupported::check_query(call.query)?;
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
        unsupported::check_headers(call.headers)?;
        let mut options = object_headers::writer_options(call.headers)?;
        options.condition = object_headers::write_condition(call.headers)?;
        check_size(call.payload.size())?;
        let writer = self.store.object_writer(bucket, name, options).await?;
        let (Object { etag, .. }, digests) = receive(call.payload, writer).await?;
        let mut answer = answer::empty(StatusCode::OK);
        object_headers::write_etag(&etag, answer.headers_mut());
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

#[cfg(test)]
#[path = "tests/objects.rs"]
mod tests;
