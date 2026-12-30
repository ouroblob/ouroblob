use std::borrow::Cow;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures_util::StreamExt;
use futures_util::stream;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::HeaderValue;
use hyper::header::LOCATION;

use crate::ObjectEntry;
use crate::ObjectList;
use crate::Part;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadEntry;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::checksum::Sum;
use crate::encoding::Query;
use crate::encoding::encode_path;
use crate::encoding::iso8601;
use crate::gateway;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::check_name;
use crate::gateway::method_not_allowed;
use crate::payload::Payload;
use crate::xml;
use crate::xml::CreateBucketConfiguration;
use crate::xml::Delete;
use crate::xml::ObjectToDelete;
use crate::xml::Xml;
use crate::xml::malformed;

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
        if let Some(setting) = find_setting(call.query) {
            self.store.bucket_get(bucket).await?;
            return answer_setting(setting, &call);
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
                gateway::check_query(call.query)?;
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
        gateway::check_query(call.query)?;
        gateway::check_headers(call.headers)?;
        if call.payload.size() > 0 {
            xml::read::<CreateBucketConfiguration>(call.payload).await?;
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

/// The query parameters that ask for something of a bucket that it can't have.
const SETTINGS: [&str; 22] = [
    "accelerate",
    "acl",
    "analytics",
    "cors",
    "encryption",
    "intelligent-tiering",
    "inventory",
    "lifecycle",
    "location",
    "logging",
    "metrics",
    "notification",
    "object-lock",
    "ownershipControls",
    "policy",
    "policyStatus",
    "publicAccessBlock",
    "replication",
    "requestPayment",
    "tagging",
    "versioning",
    "website",
];

/// Returns the setting that a request is about, if it is about one.
pub(crate) fn find_setting(query: &Query) -> Option<&'static str> {
    SETTINGS.into_iter().find(|setting| query.has(setting))
}

/// Answers a request about a setting of a bucket that is there: what S3 says of one
/// that nobody has configured.
pub(crate) fn answer_setting(setting: &str, call: &Call<'_>) -> Result<Answer, S3Error> {
    match *call.method {
        Method::GET => get_setting(setting, call.region),
        Method::PUT if setting == "acl" => gateway::put_access_control(call.headers),
        // It has none
        Method::DELETE if get_setting(setting, "").is_err_and(|error| error.code != Code::NotImplemented) => {
            Ok(answer::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(not_implemented(setting)),
    }
}

fn get_setting(setting: &str, region: &str) -> Result<Answer, S3Error> {
    let document = match setting {
        "accelerate" => Xml::document("AccelerateConfiguration", |_| {}),
        "acl" => access_control(),
        "location" => {
            // This one has no name
            let region = if region == "us-east-1" { "" } else { region };
            Xml::text_document("LocationConstraint", region)
        }
        "logging" => Xml::document("BucketLoggingStatus", |_| {}),
        "notification" => Xml::document("NotificationConfiguration", |_| {}),
        "ownershipControls" => Xml::document("OwnershipControls", |xml| {
            xml.element("Rule", |xml| xml.text("ObjectOwnership", "BucketOwnerEnforced"));
        }),
        "requestPayment" => {
            Xml::document("RequestPaymentConfiguration", |xml| xml.text("Payer", "BucketOwner"))
        }
        "versioning" => Xml::document("VersioningConfiguration", |_| {}),
        _ => {
            let code = match setting {
                "cors" => Code::NoSuchCORSConfiguration,
                "encryption" => Code::ServerSideEncryptionConfigurationNotFoundError,
                "lifecycle" => Code::NoSuchLifecycleConfiguration,
                "object-lock" => Code::ObjectLockConfigurationNotFoundError,
                "policy" | "policyStatus" => Code::NoSuchBucketPolicy,
                "publicAccessBlock" => Code::NoSuchPublicAccessBlockConfiguration,
                "replication" => Code::ReplicationConfigurationNotFoundError,
                "tagging" => Code::NoSuchTagSet,
                "website" => Code::NoSuchWebsiteConfiguration,
                _ => return Err(not_implemented(setting)),
            };
            return Err(S3Error::new(code, "The bucket has no such configuration."));
        }
    };
    Ok(answer::xml(document))
}

/// Says that the owner has full control, of a bucket or an object.
pub(crate) fn access_control() -> String {
    Xml::document("AccessControlPolicy", |xml| {
        owner(xml);
        xml.element("AccessControlList", |xml| {
            xml.element("Grant", |xml| {
                let user =
                    "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"";
                xml.element_with("Grantee", user, |xml| {
                    xml.text("ID", OWNER);
                    xml.text("DisplayName", OWNER);
                });
                xml.text("Permission", "FULL_CONTROL");
            });
        });
    })
}

fn not_implemented(setting: &str) -> S3Error {
    S3Error::not_implemented(&format!("The configuration of {setting}"))
}

/// The most entries of a page, and how many it has if the client doesn't say.
const MAX_ENTRIES: usize = 1000;

/// What all requests for lists have in their query.
pub(crate) struct ListOptions<'a> {
    pub(crate) prefix: &'a str,
    pub(crate) delimiter: Option<&'a str>,
    /// How many entries the client wants at most.
    pub(crate) limit: usize,
    encodes_names: bool,
}

impl<'a> ListOptions<'a> {
    /// `limit` is the name of the parameter that has it.
    pub(crate) fn parse(query: &'a Query, limit: &str) -> Result<Self, S3Error> {
        let encodes_names = match query.get("encoding-type") {
            None => false,
            Some("url") => true,
            Some(_) => return Err(S3Error::invalid_argument("The encoding-type can only be url.")),
        };
        Ok(Self {
            prefix: query.get("prefix").unwrap_or_default(),
            delimiter: query.get("delimiter").filter(|delimiter| !delimiter.is_empty()),
            limit: parse_limit(query, limit)?,
            encodes_names,
        })
    }

    /// Writes a name as the client wants it.
    pub(crate) fn encode<'b>(&self, name: &'b str) -> Cow<'b, str> {
        if self.encodes_names { encode_path(name).into() } else { name.into() }
    }

    /// Writes what the client has asked for.
    pub(crate) fn write(&self, limit: &str, xml: &mut Xml) {
        xml.text("Prefix", self.encode(self.prefix));
        if let Some(delimiter) = self.delimiter {
            xml.text("Delimiter", self.encode(delimiter));
        }
        xml.text(limit, self.limit);
        if self.encodes_names {
            xml.text("EncodingType", "url");
        }
    }

    fn write_object(&self, object: &ObjectEntry, xml: &mut Xml) {
        xml.text("Key", self.encode(&object.name));
        xml.text("LastModified", iso8601(object.modified));
        xml.text("ETag", format_args!("\"{}\"", object.etag));
        xml.text("Size", object.size);
    }

    fn write_prefixes(&self, list: &ObjectList, xml: &mut Xml) {
        for prefix in &list.prefixes {
            xml.element("CommonPrefixes", |xml| xml.text("Prefix", self.encode(prefix)));
        }
    }
}

/// Reads how many entries a page may have.
pub(crate) fn parse_limit(query: &Query, name: &str) -> Result<usize, S3Error> {
    let Some(limit) = query.get(name) else { return Ok(MAX_ENTRIES) };
    // More than fits into an `i32` is wrong for S3 too
    let limit = limit.parse::<i32>().ok().and_then(|limit| usize::try_from(limit).ok());
    let wrong = || S3Error::invalid_argument(format!("{name} must be a number, and not negative."));
    Ok(limit.ok_or_else(wrong)?.min(MAX_ENTRIES))
}

impl<S: Store> Gateway<S> {
    /// Lists the objects of a bucket, as the old or the new version of the request wants.
    pub(crate) async fn list_objects(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-keys")?;
        let is_new = query.get("list-type") == Some("2");
        let token = query.get("continuation-token").filter(|_| is_new);
        let start_after = match token {
            Some(token) => Some(Cow::from(decode_token(token)?)),
            None => query.get(if is_new { "start-after" } else { "marker" }).map(Cow::from),
        };
        let list = self.list_page(bucket, &options, start_after.as_deref()).await?;
        let has_owner = !is_new || query.get("fetch-owner") == Some("true");
        Ok(answer::xml(Xml::document("ListBucketResult", |xml| {
            xml.text("Name", bucket);
            options.write("MaxKeys", xml);
            xml.text("IsTruncated", list.next.is_some());
            if is_new {
                xml.text("KeyCount", list.objects.len() + list.prefixes.len());
                if let Some(token) = token {
                    xml.text("ContinuationToken", token);
                }
                if let Some(start_after) = query.get("start-after") {
                    xml.text("StartAfter", options.encode(start_after));
                }
                if let Some(next) = &list.next {
                    xml.text("NextContinuationToken", BASE64_STANDARD.encode(next));
                }
            } else {
                xml.text("Marker", options.encode(query.get("marker").unwrap_or_default()));
                if let Some(next) = &list.next {
                    xml.text("NextMarker", options.encode(next));
                }
            }
            for object in &list.objects {
                xml.element("Contents", |xml| {
                    options.write_object(object, xml);
                    if has_owner {
                        owner(xml);
                    }
                    xml.text("StorageClass", "STANDARD");
                });
            }
            options.write_prefixes(&list, xml);
        })))
    }

    /// Lists the versions of the objects of a bucket: each object has one, which is `null`.
    pub(crate) async fn list_versions(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-keys")?;
        let marker = query.get("key-marker").unwrap_or_default();
        let list = self.list_page(bucket, &options, Some(marker)).await?;
        Ok(answer::xml(Xml::document("ListVersionsResult", |xml| {
            xml.text("Name", bucket);
            options.write("MaxKeys", xml);
            xml.text("KeyMarker", options.encode(marker));
            xml.text("VersionIdMarker", query.get("version-id-marker").unwrap_or_default());
            xml.text("IsTruncated", list.next.is_some());
            if let Some(next) = &list.next {
                xml.text("NextKeyMarker", options.encode(next));
                xml.text("NextVersionIdMarker", "null");
            }
            for object in &list.objects {
                xml.element("Version", |xml| {
                    options.write_object(object, xml);
                    xml.text("VersionId", "null");
                    xml.text("IsLatest", true);
                    owner(xml);
                    xml.text("StorageClass", "STANDARD");
                });
            }
            options.write_prefixes(&list, xml);
        })))
    }

    async fn list_page(
        &self,
        bucket: &str,
        options: &ListOptions<'_>,
        start_after: Option<&str>,
    ) -> Result<ObjectList, S3Error> {
        let ListOptions { prefix, delimiter, limit, .. } = *options;
        if limit == 0 {
            self.store.bucket_get(bucket).await?;
            return Ok(ObjectList::default());
        }
        Ok(self.store.object_list(bucket, prefix, delimiter, start_after, limit).await?)
    }
}

/// Reads where a page starts from a token that another page gave.
fn decode_token(token: &str) -> Result<String, S3Error> {
    let start_after = BASE64_STANDARD.decode(token).ok().and_then(|token| String::from_utf8(token).ok());
    start_after.ok_or_else(|| S3Error::invalid_argument("The continuation token is not valid."))
}

impl<S: Store> Gateway<S> {
    /// Lists the uploads of a bucket that aren't complete.
    pub(crate) async fn list_uploads(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-uploads")?;
        if options.delimiter.is_some() {
            return Err(S3Error::not_implemented("A list of uploads with a delimiter"));
        }
        let (prefix, limit) = (options.prefix, options.limit);
        let get = |name| query.get(name).filter(|marker| !marker.is_empty());
        let after = get("key-marker").map(|name| (name, get("upload-id-marker")));
        let list = self.store.upload_list(bucket, prefix, after, limit).await?;
        let next = list.uploads.last().filter(|_| list.more);
        Ok(answer::xml(Xml::document("ListMultipartUploadsResult", |xml| {
            xml.text("Bucket", bucket);
            options.write("MaxUploads", xml);
            let (name, id) = after.unwrap_or_default();
            xml.text("KeyMarker", options.encode(name));
            xml.text("UploadIdMarker", id.unwrap_or_default());
            xml.text("IsTruncated", next.is_some());
            if let Some(next) = next {
                xml.text("NextKeyMarker", options.encode(&next.name));
                xml.text("NextUploadIdMarker", &next.id);
            }
            for upload in &list.uploads {
                xml.element("Upload", |xml| {
                    xml.text("Key", options.encode(&upload.name));
                    xml.text("UploadId", &upload.id);
                    xml.text("Initiated", iso8601(upload.created));
                    write_who(xml);
                });
            }
        })))
    }

    /// Lists the parts of an upload.
    pub(crate) async fn list_parts(&self, upload: &Upload, query: &Query) -> Result<Answer, S3Error> {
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
}

/// Writes who made an upload, and how it will be stored.
fn write_who(xml: &mut Xml) {
    xml.element("Initiator", |xml| {
        xml.text("ID", OWNER);
        xml.text("DisplayName", OWNER);
    });
    owner(xml);
    xml.text("StorageClass", "STANDARD");
}

/// The most objects that one request can delete.
const MAX_OBJECTS: usize = 1000;
/// How many of them are deleted at the same time.
const AT_ONCE: usize = 16;

impl<S: Store> Gateway<S> {
    /// Deletes many objects, and tells which of them it couldn't delete.
    pub(crate) async fn delete_objects(&self, bucket: &str, payload: Payload<'_>) -> Result<Answer, S3Error> {
        let Delete { objects, quiet } = xml::read(payload).await?;
        if objects.is_empty()
            || objects.len() > MAX_OBJECTS
            || objects.iter().any(|object| object.key.is_empty())
        {
            return Err(malformed("One request deletes from 1 to 1000 objects, each with a key."));
        }
        self.store.bucket_get(bucket).await?;
        let deletions =
            stream::iter(&objects).map(|object| self.delete_one(bucket, object)).buffered(AT_ONCE);
        let results: Vec<_> = deletions.collect().await;
        Ok(answer::xml(Xml::document("DeleteResult", |xml| {
            for (ObjectToDelete { key, .. }, result) in objects.iter().zip(&results) {
                match result {
                    Ok(()) if quiet => {}
                    Ok(()) => xml.element("Deleted", |xml| xml.text("Key", key)),
                    Err(error) => xml.element("Error", |xml| {
                        xml.text("Key", key);
                        xml.text("Code", format_args!("{:?}", error.code));
                        xml.text("Message", &error.message);
                    }),
                }
            }
        })))
    }

    async fn delete_one(&self, bucket: &str, object: &ObjectToDelete) -> Result<(), S3Error> {
        if object.version_id.as_ref().is_some_and(|version| version != "null") {
            return Err(S3Error::new(Code::NoSuchVersion, "The version does not exist."));
        }
        if object.last_modified_time.is_some() || object.size.is_some() {
            return Err(S3Error::not_implemented("This condition of a delete"));
        }
        check_name(&object.key)?;
        self.delete_if(bucket, &object.key, object.etag.as_deref()).await
    }
}

#[cfg(test)]
#[path = "tests/buckets.rs"]
mod tests;
