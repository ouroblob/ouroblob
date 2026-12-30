use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::header::EXPECT;
use hyper::header::HOST;
use hyper::header::HeaderValue;
use uuid::Uuid;

use crate::Store;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::auth;
use crate::auth::Keys;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::payload::Payload;
use crate::payload::RequestBody;

/// Where anyone can ask if the server runs. No bucket can have this name.
const HEALTHY: &str = "/-/healthy";

/// What all threads need to know to understand a request.
pub(crate) struct Settings {
    pub(crate) keys: Keys,
    pub(crate) domain: Option<String>,
    pub(crate) region: Option<String>,
}

/// Answers the requests of one thread.
pub(crate) struct Gateway<S> {
    pub(crate) store: S,
    pub(crate) settings: Arc<Settings>,
}

/// A request whose signature is right.
pub(crate) struct Call<'a> {
    pub(crate) method: &'a Method,
    /// The path, as the client sent it.
    pub(crate) path: &'a str,
    pub(crate) query: &'a Query,
    pub(crate) headers: &'a HeaderMap,
    /// The region that the client should hear.
    pub(crate) region: &'a str,
    pub(crate) request_id: &'a str,
    pub(crate) payload: Payload<'a>,
}

impl<S: Store> Gateway<S> {
    /// Answers a request, whatever it is.
    pub(crate) async fn answer(&self, request: Request<Incoming>) -> Answer {
        let (head, body) = request.into_parts();
        let (method, path) = (&head.method, head.uri.path());
        let host = head.headers.get(HOST).and_then(|host| host.to_str().ok()).unwrap_or_default();
        let domain = self.settings.domain.as_deref();
        if path == HEALTHY && method == Method::GET && bucket_of_host(host, domain).is_none() {
            return Answer::new("ok\n".to_owned().into());
        }
        let request_id = Uuid::new_v4().simple().to_string()[..16].to_ascii_uppercase();
        let mut body = RequestBody::new(body, head.headers.contains_key(EXPECT));

        let answered: Result<Answer, S3Error> = async {
            // Who sends it
            let wrong_uri = || S3Error::new(Code::InvalidURI, "The URI can't be read.");
            let decoded_path = decode_path(path).ok_or_else(wrong_uri)?;
            let mut query = Query::parse(head.uri.query().unwrap_or_default()).ok_or_else(wrong_uri)?;
            let now = SystemTime::now();
            let access = self.settings.keys.check(method, &decoded_path, &query, &head.headers, now)?;
            let mut headers = head.headers.clone();
            if access.is_presigned {
                auth::take_headers(&mut query, &mut headers)?;
            } else {
                auth::refuse_headers(&query)?;
            }

            // What it is about
            let address = Address::find(host, &decoded_path, domain)?;
            let region = self.settings.region.as_deref().unwrap_or(&access.region);
            let payload = Payload::new(&mut body, &headers, access.content)?;
            let call = Call {
                method,
                path,
                query: &query,
                headers: &headers,
                region,
                request_id: &request_id,
                payload,
            };
            match address {
                Address::Service => self.service_call(call).await,
                Address::Bucket(bucket) => self.bucket_call(bucket, call).await,
                Address::Object(bucket, name) => self.object_call(bucket, name, call).await,
            }
        }
        .await;

        let mut answer = match answered {
            Ok(answer) => answer,
            Err(error) => {
                body.drain().await;
                // Not to have something isn't a failure
                if error.code.status().is_server_error() && error.code != Code::NotImplemented {
                    tracing::warn!(request_id, %error, "a request failed");
                } else {
                    tracing::debug!(request_id, %error, "a request failed");
                }
                answer::error(&error, path, &request_id)
            }
        };
        let request_id = HeaderValue::try_from(request_id).expect("it has only hex digits");
        answer.headers_mut().insert("x-amz-request-id", request_id);
        answer
    }
}

pub(crate) fn method_not_allowed() -> S3Error {
    S3Error::new(Code::MethodNotAllowed, "This method is not allowed for this resource.")
}

/// The most bytes that the name of an object has.
const MAX_NAME: usize = 1024;

/// What a request is about: nothing, a bucket, or an object in it. The names are valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Address<'a> {
    Service,
    Bucket(&'a str),
    Object(&'a str, &'a str),
}

impl<'a> Address<'a> {
    /// Reads it from the decoded path and from the host, which has the bucket if it is
    /// a subdomain of `domain`.
    pub(crate) fn find(host: &'a str, path: &'a str, domain: Option<&str>) -> Result<Self, S3Error> {
        let path = path.strip_prefix('/').unwrap_or(path);
        match bucket_of_host(host, domain) {
            Some(bucket) => Self::new(bucket, path),
            None if path.is_empty() => Ok(Self::Service),
            None => {
                let (bucket, name) = path.split_once('/').unwrap_or((path, ""));
                Self::new(bucket, name)
            }
        }
    }

    /// `name` is empty if it is about the bucket.
    pub(crate) fn new(bucket: &'a str, name: &'a str) -> Result<Self, S3Error> {
        let is_plain = |character: char| character.is_ascii_lowercase() || character.is_ascii_digit();
        let is_valid = (3..=63).contains(&bucket.len())
            && bucket.starts_with(is_plain)
            && bucket.ends_with(is_plain)
            && bucket.chars().all(|character| is_plain(character) || "-.".contains(character))
            && !bucket.contains("..")
            && bucket.parse::<Ipv4Addr>().is_err();
        if !is_valid {
            return Err(S3Error::new(Code::InvalidBucketName, "The name of the bucket is not valid."));
        }
        if name.is_empty() {
            return Ok(Self::Bucket(bucket));
        }
        check_name(name)?;
        Ok(Self::Object(bucket, name))
    }
}

/// Returns the bucket if the host is a subdomain of `domain`.
pub(crate) fn bucket_of_host<'a>(host: &'a str, domain: Option<&str>) -> Option<&'a str> {
    let host = host.rsplit_once(':').map_or(host, |(host, _)| host);
    let domain = domain?;
    let (bucket, rest) = host.split_at_checked(host.len().checked_sub(domain.len())?)?;
    bucket.strip_suffix('.').filter(|bucket| !bucket.is_empty() && rest.eq_ignore_ascii_case(domain))
}

/// Checks the name of an object, which isn't empty.
pub(crate) fn check_name(name: &str) -> Result<(), S3Error> {
    if name.len() > MAX_NAME {
        return Err(S3Error::new(Code::KeyTooLongError, "The key is too long."));
    }
    Ok(())
}

/// The start of headers that ask for something that isn't there. To store an object
/// without a word would be wrong.
const NOT_IMPLEMENTED: [(&str, &str); 7] = [
    ("x-amz-bucket-object-lock-enabled", "Object lock"),
    ("x-amz-object-lock-", "Object lock"),
    ("x-amz-server-side-encryption", "Encryption"),
    ("x-amz-copy-source-server-side-encryption", "Encryption"),
    ("x-amz-tagging", "Tagging"),
    ("x-amz-website-redirect-location", "Redirecting"),
    ("x-amz-write-offset-bytes", "Appending"),
];

/// Refuses a request that writes something if a header asks for what isn't there.
pub(crate) fn check_headers(headers: &HeaderMap) -> Result<(), S3Error> {
    for (name, value) in headers {
        let (name, value) = (name.as_str(), value.to_str().unwrap_or_default());
        let has_acl = match name {
            "x-amz-acl" => !["private", "bucket-owner-full-control"].contains(&value),
            "x-amz-object-ownership" => value != "BucketOwnerEnforced",
            _ => name.starts_with("x-amz-grant-"),
        };
        if has_acl {
            return Err(no_access_control());
        }
        if name == "x-amz-storage-class" && value != "STANDARD" {
            return Err(S3Error::new(Code::InvalidStorageClass, "The only storage class is STANDARD."));
        }
        if value.eq_ignore_ascii_case("false") || name == "x-amz-tagging-directive" {
            continue;
        }
        if let Some((_, what)) = NOT_IMPLEMENTED.iter().find(|(start, _)| name.starts_with(start)) {
            return Err(S3Error::not_implemented(what));
        }
    }
    Ok(())
}

/// Answers a request that sets the access control list of a bucket or an object: one
/// that says what is true anyway is fine.
pub(crate) fn put_access_control(headers: &HeaderMap) -> Result<Answer, S3Error> {
    check_headers(headers)?;
    if !headers.contains_key("x-amz-acl") {
        return Err(no_access_control());
    }
    Ok(answer::empty(StatusCode::OK))
}

fn no_access_control() -> S3Error {
    S3Error::new(Code::AccessControlListNotSupported, "Access control lists are not supported.")
}

/// Refuses a request if its query asks for something that isn't known: it may be about
/// a part or a setting of an object, and not about the object.
pub(crate) fn check_query(query: &Query) -> Result<(), S3Error> {
    match query.iter().find(|(name, _)| !["versionId", "x-id"].contains(name)) {
        None => check_version(query),
        Some((name, _)) => Err(S3Error::not_implemented(&format!("The query parameter {name}"))),
    }
}

/// Refuses to do anything with a version, as there are none.
pub(crate) fn check_version(query: &Query) -> Result<(), S3Error> {
    match query.get("versionId") {
        None | Some("null") => Ok(()),
        Some(_) => Err(S3Error::new(Code::NoSuchVersion, "The version does not exist.")),
    }
}

#[cfg(test)]
#[path = "tests/gateway.rs"]
mod tests;
