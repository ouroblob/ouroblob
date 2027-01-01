use std::cell::Cell;
use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::ops::Range;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::time::Instant;
use std::time::SystemTime;

use futures_rustls::rustls::ServerConfig;
use hyper::HeaderMap;
use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Body;
use hyper::body::Incoming;
use hyper::header::CONTENT_LENGTH;
use hyper::header::EXPECT;
use hyper::header::HOST;
use hyper::header::HeaderValue;
use hyper::header::ORIGIN;
use ouroblob_metrics::Calls;
use ouroblob_metrics::Counter;
use ouroblob_metrics::Page;
use ouroblob_metrics::Verdict;
use uuid::Uuid;

use crate::Store;
use crate::Upload;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::auth;
use crate::auth::Keys;
use crate::auth::amz_name;
use crate::buckets;
use crate::cors;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::object_read;
use crate::object_write;
use crate::object_write::COPY_SOURCE;
use crate::payload::Payload;
use crate::payload::RequestBody;
use crate::xml;
use crate::xml::Tag;
use crate::xml::Tagging;

/// Where anyone can ask if the server runs. No bucket can have this name.
const HEALTHY: &str = "/-/healthy";

/// The requests by what they are about, and the bytes of their bodies.
static LISTS: Calls = Calls::new();
static GETS: Calls = Calls::new();
static HEADS: Calls = Calls::new();
static PUTS: Calls = Calls::new();
static COPIES: Calls = Calls::new();
static DELETES: Calls = Calls::new();
static OTHERS: Calls = Calls::new();
static RECEIVED_BYTES: Counter = Counter::new();
static SENT_BYTES: Counter = Counter::new();

/// Writes what the gateways of this process have done.
pub fn metrics(page: &mut Page) {
    page.calls(
        "ouroblob_gateway_requests",
        "The requests of clients. They take until the answer begins.",
        &[
            ("list", &LISTS),
            ("get", &GETS),
            ("head", &HEADS),
            ("put", &PUTS),
            ("copy", &COPIES),
            ("delete", &DELETES),
            ("other", &OTHERS),
        ],
    );
    let bytes = [("direction=\"received\"", RECEIVED_BYTES.get()), ("direction=\"sent\"", SENT_BYTES.get())];
    page.counter("ouroblob_gateway_bytes_total", "The bodies of requests and answers.", bytes);
}

/// What all threads need to know to understand a request.
#[derive(Debug)]
pub(crate) struct Settings {
    pub(crate) keys: RwLock<Arc<Keys>>,
    pub(crate) domain: Option<String>,
    pub(crate) region: Option<String>,
    /// How connections are encrypted, if they are.
    pub(crate) tls: Option<RwLock<Arc<ServerConfig>>>,
    /// When the certificate for that counts.
    pub(crate) validity: RwLock<Option<Range<SystemTime>>>,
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
    /// `https` if the connection is encrypted, or else `http`.
    pub(crate) scheme: &'static str,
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
        let (since, calls, is_signed) = (Instant::now(), Cell::new(&OTHERS), Cell::new(false));
        let request_id = Uuid::new_v4().simple().to_string()[..16].to_ascii_uppercase();
        let mut body = RequestBody::new(body, head.headers.contains_key(EXPECT));

        let not_allowed =
            || S3Error::new(Code::MethodNotAllowed, "This method is not allowed for this resource.");
        let answered: Result<Answer, S3Error> = async {
            // Who sends it
            let wrong_uri = || S3Error::new(Code::InvalidURI, "The URI can't be read.");
            let decoded_path = decode_path(path).ok_or_else(wrong_uri)?;
            let mut query = Query::parse(head.uri.query().unwrap_or_default()).ok_or_else(wrong_uri)?;
            if method == Method::OPTIONS {
                return match Address::find(host, &decoded_path, domain)? {
                    Address::Bucket(bucket) | Address::Object(bucket, _) => {
                        self.preflight(bucket, &head.headers).await
                    }
                    Address::Service => Err(not_allowed()),
                };
            }
            let now = SystemTime::now();
            let keys = self.settings.keys.read().unwrap_or_else(PoisonError::into_inner).clone();
            let access = keys.check(method, &decoded_path, &query, &head.headers, now)?;
            is_signed.set(true);
            if let Some(wrong_time) = access.wrong_time {
                return Err(wrong_time);
            }
            let mut headers = head.headers.clone();
            if access.is_presigned {
                auth::take_headers(&mut query, &mut headers)?;
            } else if let Some((name, _)) = query.iter().find(|(name, _)| amz_name(name).is_some()) {
                // They would mean nothing
                let message = format!("{name} can only be in the query of a presigned URL.");
                return Err(S3Error::invalid_argument(message));
            }

            // What it is about
            let address = Address::find(host, &decoded_path, domain)?;
            calls.set(match (address, method) {
                (Address::Service | Address::Bucket(_), &Method::GET) => &LISTS,
                (Address::Object(..), &Method::GET) => &GETS,
                (_, &Method::HEAD) => &HEADS,
                (Address::Object(..), &Method::PUT) if head.headers.contains_key(COPY_SOURCE) => &COPIES,
                (Address::Object(..), &Method::PUT) => &PUTS,
                (_, &Method::DELETE) => &DELETES,
                _ => &OTHERS,
            });
            let bucket = match address {
                Address::Service => None,
                Address::Bucket(bucket) | Address::Object(bucket, _) => Some(bucket),
            };
            let is_copy = method == Method::PUT && headers.contains_key(COPY_SOURCE);
            let copied = if is_copy { Some(object_write::source(&headers)?.0) } else { None };
            if access.key.read_only && ![Method::GET, Method::HEAD].contains(method) {
                return Err(S3Error::new(Code::AccessDenied, "Access denied: this key can only read."));
            }
            if let Some(bucket) =
                bucket.into_iter().chain(copied.as_deref()).find(|it| !access.key.allows(it))
            {
                let message = format!("Access denied: this key can't use the bucket {bucket}.");
                return Err(S3Error::new(Code::AccessDenied, message));
            }
            let region = self.settings.region.as_deref().unwrap_or(&access.region);
            let payload = Payload::new(&mut body, &headers, access.content)?;
            let call = Call {
                method,
                path,
                query: &query,
                headers: &headers,
                region,
                request_id: &request_id,
                scheme: if self.settings.tls.is_some() { "https" } else { "http" },
                payload,
            };
            let (bucket, name) = match address {
                Address::Service if method == Method::GET => {
                    return self.list_buckets(&query, access.key).await;
                }
                Address::Service => return Err(not_allowed()),
                Address::Bucket(bucket) => {
                    if let Some(setting) = buckets::SETTINGS.into_iter().find(|setting| query.has(setting)) {
                        let found = self.store.bucket_get(bucket).await?;
                        return match setting {
                            "cors" => self.configure_cors(found, call).await,
                            "lifecycle" => self.configure_expiry(found, call).await,
                            _ => buckets::answer_setting(setting, &call),
                        };
                    }
                    return match *method {
                        Method::GET if query.has("uploads") => self.list_uploads(bucket, &query).await,
                        Method::GET if query.has("versions") => self.list_versions(bucket, &query).await,
                        Method::GET => self.list_objects(bucket, &query).await,
                        Method::POST if query.has("delete") => {
                            self.delete_objects(bucket, call.payload).await
                        }
                        Method::PUT => self.create_bucket(bucket, call).await,
                        Method::HEAD => {
                            self.store.bucket_get(bucket).await?;
                            let mut answer = answer::empty(StatusCode::OK);
                            if let Ok(region) = HeaderValue::try_from(region) {
                                answer.headers_mut().insert("x-amz-bucket-region", region);
                            }
                            Ok(answer)
                        }
                        Method::DELETE => self.delete_bucket(bucket, &query).await,
                        _ => Err(not_allowed()),
                    };
                }
                Address::Object(bucket, name) => (bucket, name),
            };

            // An upload of the object
            if let Some(id) = query.get("uploadId") {
                let upload = Upload { bucket: bucket.to_owned(), name: name.to_owned(), id: id.to_owned() };
                return match *method {
                    Method::GET => self.list_parts(&upload, &query).await,
                    Method::PUT => self.upload_part(&upload, call).await,
                    Method::POST => self.complete_upload(&upload, call).await,
                    Method::DELETE => {
                        self.store.upload_abort(&upload).await?;
                        Ok(answer::empty(StatusCode::NO_CONTENT))
                    }
                    _ => Err(not_allowed()),
                };
            }
            if method == Method::POST && query.has("uploads") {
                return self.create_upload(bucket, name, &call).await;
            }

            // The object itself
            if method == Method::GET
                && let Some(setting) = object_read::SETTINGS.into_iter().find(|setting| query.has(setting))
            {
                return self.get_object_setting(bucket, name, setting, &call).await;
            }
            if [Method::GET, Method::HEAD].contains(method) {
                let answer = self.get_object(bucket, name, &call).await;
                let refused = [StatusCode::PRECONDITION_FAILED, StatusCode::RANGE_NOT_SATISFIABLE];
                if !matches!(&answer, Err(error) if refused.contains(&error.code.status())) {
                    return answer;
                }
                // The object may be another one by now
                self.store.object_refresh(bucket, name).await?;
                return self.get_object(bucket, name, &call).await;
            }
            if method == Method::PUT && query.has("acl") {
                check_version(&query)?;
                self.store.object_head(bucket, name).await?;
                return put_access_control(&headers);
            }
            if query.has("tagging") {
                check_version(&query)?;
                let (tags, status) = match *method {
                    Method::PUT => {
                        let Tagging { set } = xml::read(call.payload).await?;
                        let tags = set.tags.into_iter().map(|Tag { key, value }| (key, value));
                        (object_write::check_tags(tags)?, StatusCode::OK)
                    }
                    Method::DELETE => (BTreeMap::new(), StatusCode::NO_CONTENT),
                    _ => return Err(not_allowed()),
                };
                self.store.object_tag(bucket, name, tags).await?;
                return Ok(answer::empty(status));
            }
            check_query(&query)?;
            match *method {
                Method::PUT if headers.contains_key(COPY_SOURCE) => {
                    self.copy_object(bucket, name, &call).await
                }
                Method::PUT => self.put_object(bucket, name, call).await,
                Method::DELETE => self.delete_object(bucket, name, &call).await,
                _ => Err(not_allowed()),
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
        // Pages of other origins see even an error only if a rule of the bucket allows it. For those
        // without a key, nobody asks for the bucket: they could keep the store busy
        if method != Method::OPTIONS
            && is_signed.get()
            && let Some(origin) = head.headers.get(ORIGIN)
            && let Some(path) = decode_path(path)
            && let Ok(Address::Bucket(bucket) | Address::Object(bucket, _)) =
                Address::find(host, &path, domain)
            && let Ok(bucket) = self.store.bucket_get(bucket).await
        {
            cors::allow(&bucket.cors, origin, method.as_str(), &[], answer.headers_mut());
        }
        let request_id = HeaderValue::try_from(request_id).expect("it has only hex digits");
        answer.headers_mut().insert("x-amz-request-id", request_id);

        // Not to have something isn't a failure
        calls.get().add(
            since,
            match answer.status() {
                status if status == StatusCode::NOT_IMPLEMENTED || status.is_client_error() => {
                    Verdict::Refused
                }
                status if status.is_server_error() => Verdict::Failed,
                _ => Verdict::Done,
            },
        );
        let received = head.headers.get(CONTENT_LENGTH).and_then(|length| length.to_str().ok()?.parse().ok());
        RECEIVED_BYTES.add(received.unwrap_or_default());
        if method != Method::HEAD {
            SENT_BYTES.add(answer.body().size_hint().exact().unwrap_or_default());
        }
        answer
    }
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
const NOT_IMPLEMENTED: [(&str, &str); 6] = [
    ("x-amz-bucket-object-lock-enabled", "Object lock"),
    ("x-amz-object-lock-", "Object lock"),
    ("x-amz-server-side-encryption", "Encryption"),
    ("x-amz-copy-source-server-side-encryption", "Encryption"),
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
        if value.eq_ignore_ascii_case("false") {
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
