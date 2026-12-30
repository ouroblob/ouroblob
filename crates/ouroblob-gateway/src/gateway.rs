use std::sync::Arc;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::Method;
use hyper::Request;
use hyper::body::Incoming;
use hyper::header::EXPECT;
use hyper::header::HOST;
use hyper::header::HeaderValue;
use hyper::http::request::Parts;
use uuid::Uuid;

use crate::ServerOptions;
use crate::Store;
use crate::address::Address;
use crate::address::bucket_of_host;
use crate::answer;
use crate::answer::Answer;
use crate::auth::Keys;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::payload::Payload;
use crate::presigned;
use crate::request_body::RequestBody;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// Where anyone can ask if the server runs. No bucket can have this name.
const HEALTHY: &str = "/-/healthy";

/// What all threads need to know to understand a request.
pub(crate) struct Settings {
    keys: Keys,
    domain: Option<String>,
    region: Option<String>,
}

impl Settings {
    pub(crate) fn new(options: &ServerOptions) -> Self {
        let ServerOptions { keys, domain, region, .. } = options;
        Self { keys: Keys::new(keys.clone()), domain: domain.clone(), region: region.clone() }
    }
}

/// Answers the requests of one thread.
pub(crate) struct Gateway<S> {
    pub(crate) store: S,
    settings: Arc<Settings>,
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
    pub(crate) fn new(store: S, settings: Arc<Settings>) -> Self {
        Self { store, settings }
    }

    /// Answers a request, whatever it is.
    pub(crate) async fn answer(&self, request: Request<Incoming>) -> Answer {
        let (head, body) = request.into_parts();
        let path = head.uri.path();
        let host = head.headers.get(HOST).and_then(|host| host.to_str().ok()).unwrap_or_default();
        let domain = self.settings.domain.as_deref();
        if path == HEALTHY && head.method == Method::GET && bucket_of_host(host, domain).is_none() {
            return Answer::new("ok\n".to_owned().into());
        }
        let request_id = Uuid::new_v4().simple().to_string()[..16].to_ascii_uppercase();
        let mut body = RequestBody::new(body, head.headers.contains_key(EXPECT));
        let mut answer = match self.check(&head, host, &request_id, &mut body).await {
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

    /// Finds out who sends the request, and what it is about.
    async fn check(
        &self,
        head: &Parts,
        host: &str,
        request_id: &str,
        body: &mut RequestBody,
    ) -> Result<Answer, S3Error> {
        let wrong_uri = || S3Error::new(Code::InvalidURI, "The URI can't be read.");
        let path = head.uri.path();
        let decoded_path = decode_path(path).ok_or_else(wrong_uri)?;
        let mut query = Query::parse(head.uri.query().unwrap_or_default()).ok_or_else(wrong_uri)?;
        let (method, headers) = (&head.method, &head.headers);
        let access = self.settings.keys.check(method, &decoded_path, &query, headers, SystemTime::now())?;
        let mut with_query = headers.clone();
        if access.is_presigned {
            presigned::take_headers(&mut query, &mut with_query)?;
        } else {
            presigned::refuse_headers(&query)?;
        }
        let headers = &with_query;
        let address = Address::find(host, &decoded_path, self.settings.domain.as_deref())?;
        let region = self.settings.region.as_deref().unwrap_or(&access.region);
        let payload = Payload::new(body, headers, access.content)?;
        let call = Call { method, path, query: &query, headers, region, request_id, payload };
        self.route(address, call).await
    }

    async fn route(&self, address: Address<'_>, call: Call<'_>) -> Result<Answer, S3Error> {
        match address {
            Address::Service => self.service_call(call).await,
            Address::Bucket(bucket) => self.bucket_call(bucket, call).await,
            Address::Object(bucket, name) => self.object_call(bucket, name, call).await,
        }
    }
}

pub(crate) fn method_not_allowed() -> S3Error {
    S3Error::new(Code::MethodNotAllowed, "This method is not allowed for this resource.")
}

#[cfg(test)]
#[path = "tests/gateway.rs"]
mod tests;
