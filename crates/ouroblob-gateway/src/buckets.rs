use hyper::Method;
use hyper::StatusCode;
use hyper::header::HeaderValue;
use hyper::header::LOCATION;

use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadEntry;
use crate::answer;
use crate::answer::Answer;
use crate::bucket_settings;
use crate::encoding::iso8601;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::method_not_allowed;
use crate::s3_error::S3Error;
use crate::unsupported;
use crate::xml::Xml;
use crate::xml_request;
use crate::xml_request::CreateBucketConfiguration;

/// Who owns everything, as there is nobody else.
pub(crate) const OWNER: &str = "ouroblob";

/// How many uploads are asked for at once.
const UPLOADS_AT_ONCE: usize = 1000;

/// Writes who owns something.
pub(crate) fn owner(xml: &mut Xml) {
    xml.element("Owner", |xml| {
        xml.text("ID", OWNER);
        xml.text("DisplayName", OWNER);
    });
}

impl<S: Store> Gateway<S> {
    /// Answers a request that is about no bucket.
    pub(crate) async fn service_call(&self, call: Call<'_>) -> Result<Answer, S3Error> {
        if call.method != Method::GET {
            return Err(method_not_allowed());
        }
        let limit = match call.query.get("max-buckets").map(str::parse::<usize>) {
            None => usize::MAX,
            Some(Ok(limit)) if limit > 0 => limit,
            Some(_) => return Err(S3Error::invalid_argument("max-buckets must be a positive number.")),
        };
        let prefix = call.query.get("prefix").unwrap_or_default();
        let after = call.query.get("continuation-token").unwrap_or_default();
        let mut buckets = self.store.bucket_list().await?;
        buckets.retain(|bucket| bucket.name.starts_with(prefix) && bucket.name.as_str() > after);
        let has_more = buckets.len() > limit;
        buckets.truncate(limit);
        Ok(answer::xml(Xml::document("ListAllMyBucketsResult", |xml| {
            owner(xml);
            xml.element("Buckets", |xml| {
                for bucket in &buckets {
                    xml.element("Bucket", |xml| {
                        xml.text("Name", &bucket.name);
                        xml.text("CreationDate", iso8601(bucket.created));
                    });
                }
            });
            if let Some(last) = buckets.last().filter(|_| has_more) {
                xml.text("ContinuationToken", &last.name);
            }
        })))
    }

    /// Answers a request that is about a bucket.
    pub(crate) async fn bucket_call(&self, bucket: &str, call: Call<'_>) -> Result<Answer, S3Error> {
        if let Some(setting) = bucket_settings::find(call.query) {
            self.store.bucket_get(bucket).await?;
            return bucket_settings::answer(setting, &call);
        }
        match *call.method {
            Method::GET if call.query.has("uploads") => self.list_uploads(bucket, call.query).await,
            Method::GET if call.query.has("versions") => self.list_versions(bucket, call.query).await,
            Method::GET => self.list_objects(bucket, call.query).await,
            Method::POST if call.query.has("delete") => self.delete_objects(bucket, call.payload).await,
            Method::PUT => self.create_bucket(bucket, call).await,
            Method::HEAD => {
                self.store.bucket_get(bucket).await?;
                let mut answer = answer::empty(StatusCode::OK);
                if let Ok(region) = HeaderValue::try_from(call.region) {
                    answer.headers_mut().insert("x-amz-bucket-region", region);
                }
                Ok(answer)
            }
            Method::DELETE => {
                unsupported::check_query(call.query)?;
                self.delete_bucket(bucket).await?;
                Ok(answer::empty(StatusCode::NO_CONTENT))
            }
            _ => Err(method_not_allowed()),
        }
    }

    /// Deletes a bucket without objects. As in S3, uploads that aren't complete go away with
    /// it.
    async fn delete_bucket(&self, bucket: &str) -> Result<(), StoreError> {
        let deleted = self.store.bucket_delete(bucket).await;
        if !matches!(deleted, Err(StoreError::BucketNotEmpty)) {
            return deleted;
        }
        if !self.store.object_list(bucket, "", None, None, 1).await?.objects.is_empty() {
            return deleted;
        }
        loop {
            let list = self.store.upload_list(bucket, "", None, UPLOADS_AT_ONCE).await?;
            for UploadEntry { name, id, .. } in list.uploads {
                let upload = Upload { bucket: bucket.to_owned(), name, id };
                match self.store.upload_abort(&upload).await {
                    // Another one was faster
                    Ok(()) | Err(StoreError::NoUpload) => {}
                    Err(error) => return Err(error),
                }
            }
            if !list.more {
                return self.store.bucket_delete(bucket).await;
            }
        }
    }

    async fn create_bucket(&self, bucket: &str, call: Call<'_>) -> Result<Answer, S3Error> {
        unsupported::check_query(call.query)?;
        unsupported::check_headers(call.headers)?;
        if call.payload.size() > 0 {
            xml_request::read::<CreateBucketConfiguration>(call.payload).await?;
        }
        match self.store.bucket_create(bucket).await {
            // Only there, S3 takes this for a success
            Err(StoreError::BucketExists) if call.region == "us-east-1" => {}
            created => created?,
        }
        let mut answer = answer::empty(StatusCode::OK);
        let location =
            HeaderValue::try_from(format!("/{bucket}")).expect("the name has only plain characters");
        answer.headers_mut().insert(LOCATION, location);
        Ok(answer)
    }
}

#[cfg(test)]
#[path = "tests/buckets.rs"]
mod tests;
