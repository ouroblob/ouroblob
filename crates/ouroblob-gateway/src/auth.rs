use std::collections::HashMap;
use std::time::Duration;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::Method;
use hyper::header::AUTHORIZATION;

use crate::AccessKey;
use crate::content::ChunkSigner;
use crate::content::Content;
use crate::encoding::Query;
use crate::encoding::parse_basic;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::signature::ALGORITHM;
use crate::signature::SIGNATURE_PARAMETER;
use crate::signature::Signer;
use crate::signature::hash_request;

/// How wrong the clock of a client may be.
const MAX_SKEW: Duration = Duration::from_secs(15 * 60);
/// The longest that a presigned URL can be valid, in seconds: a week.
const MAX_EXPIRES: u64 = 7 * 24 * 60 * 60;

/// The secret keys, by their access keys.
pub(crate) struct Keys(HashMap<String, String>);

/// What the signature of a request says.
#[derive(Debug)]
pub(crate) struct Access {
    /// The region that the client believes to talk to. Any is fine.
    pub(crate) region: String,
    pub(crate) content: Content,
    /// Whether the signature is in the URL.
    pub(crate) is_presigned: bool,
}

/// A signature, and what it takes to check it.
struct Claim<'a> {
    access_key: &'a str,
    date: &'a str,
    region: &'a str,
    time: &'a str,
    signed_headers: Vec<&'a str>,
    signature: &'a str,
    /// For how long it is valid, if it is in the URL.
    expires: Option<Duration>,
}

impl Keys {
    pub(crate) fn new(keys: Vec<AccessKey>) -> Self {
        Self(keys.into_iter().map(|key| (key.access_key, key.secret_key)).collect())
    }

    /// Checks that a request is signed by one of the keys, not too long ago. `path` is
    /// decoded.
    pub(crate) fn check(
        &self,
        method: &Method,
        path: &str,
        query: &Query,
        headers: &HeaderMap,
        now: SystemTime,
    ) -> Result<Access, S3Error> {
        let claim = Claim::find(query, headers)?;
        claim.check_time(now)?;
        claim.check_headers(headers)?;
        let unknown = || S3Error::new(Code::InvalidAccessKeyId, "The access key does not exist.");
        let secret_key = self.0.get(claim.access_key).ok_or_else(unknown)?;
        let signer = Signer::new(secret_key, claim.time, claim.region);
        let is_presigned = claim.expires.is_some();
        let content = content_header(query, headers, is_presigned)?;
        let hash = hash_request(method, path, query, headers, &claim.signed_headers, content);
        if !signer.verify(ALGORITHM, &hash, claim.signature) {
            let message = "The signature does not match. Check your secret key and how you sign.";
            return Err(S3Error::new(Code::SignatureDoesNotMatch, message));
        }
        let content = Content::parse(content, ChunkSigner::new(signer, claim.signature))?;
        Ok(Access { region: claim.region.to_owned(), content, is_presigned })
    }
}

impl<'a> Claim<'a> {
    fn find(query: &'a Query, headers: &'a HeaderMap) -> Result<Self, S3Error> {
        let in_query = query.has("X-Amz-Algorithm") || query.has(SIGNATURE_PARAMETER);
        match headers.get(AUTHORIZATION) {
            Some(_) if in_query => {
                Err(S3Error::invalid_argument("Only one way of signing a request is allowed."))
            }
            Some(header) => Self::from_header(header.to_str().unwrap_or_default(), headers),
            None if in_query => Self::from_query(query),
            // So clients sign with version 2
            None if query.has("AWSAccessKeyId") => Err(other_algorithm()),
            None => Err(S3Error::new(Code::AccessDenied, "Access denied: the request is not signed.")),
        }
    }

    fn from_header(header: &'a str, headers: &'a HeaderMap) -> Result<Self, S3Error> {
        let Some(fields) = header.strip_prefix(ALGORITHM) else { return Err(other_algorithm()) };
        let malformed =
            || S3Error::new(Code::AuthorizationHeaderMalformed, "The Authorization header is wrong.");
        let field = |name: &str| {
            let mut pairs = fields.split(',').filter_map(|field| field.trim().split_once('='));
            pairs.find(|(found, _)| *found == name).map(|(_, value)| value).ok_or_else(malformed)
        };
        let (access_key, date, region) = split_credential(field("Credential")?).ok_or_else(malformed)?;
        let no_time = || S3Error::new(Code::AccessDenied, "The request needs a valid x-amz-date header.");
        let time = headers.get("x-amz-date").and_then(|time| time.to_str().ok()).ok_or_else(no_time)?;
        Ok(Self {
            access_key,
            date,
            region,
            time,
            signed_headers: field("SignedHeaders")?.split(';').collect(),
            signature: field("Signature")?,
            expires: None,
        })
    }

    fn from_query(query: &'a Query) -> Result<Self, S3Error> {
        let wrong = |name: &str| {
            let message = format!("The query needs a valid {name}.");
            S3Error::new(Code::AuthorizationQueryParametersError, message)
        };
        let field = |name| query.get(name).ok_or_else(|| wrong(name));
        if field("X-Amz-Algorithm")? != ALGORITHM {
            return Err(other_algorithm());
        }
        let name = "X-Amz-Credential";
        let (access_key, date, region) = split_credential(field(name)?).ok_or_else(|| wrong(name))?;
        let name = "X-Amz-Expires";
        let expires = field(name)?.parse().ok().filter(|expires| (1..=MAX_EXPIRES).contains(expires));
        Ok(Self {
            access_key,
            date,
            region,
            time: field("X-Amz-Date")?,
            signed_headers: field("X-Amz-SignedHeaders")?.split(';').collect(),
            signature: field(SIGNATURE_PARAMETER)?,
            expires: Some(Duration::from_secs(expires.ok_or_else(|| wrong(name))?)),
        })
    }

    fn check_time(&self, now: SystemTime) -> Result<(), S3Error> {
        let denied = |message| Err(S3Error::new(Code::AccessDenied, message));
        let Some(time) = parse_basic(self.time) else { return denied("The date of the signature is wrong.") };
        if !self.time.starts_with(self.date) {
            return denied("The credential has another date than the signature.");
        }
        let is_early = now + MAX_SKEW < time;
        match self.expires {
            Some(_) if is_early => denied("The request is not valid yet."),
            Some(expires) if time + expires < now => denied("The request has expired."),
            None if is_early || time + MAX_SKEW < now => Err(S3Error::new(
                Code::RequestTimeTooSkewed,
                "The time of the request is too far from the time of the server.",
            )),
            _ => Ok(()),
        }
    }

    /// Checks that nobody on the way can add a header that matters.
    fn check_headers(&self, headers: &HeaderMap) -> Result<(), S3Error> {
        let is_signed = |name| self.signed_headers.contains(&name);
        let mut names = headers.keys().map(|name| name.as_str()).filter(|name| name.starts_with("x-amz-"));
        if is_signed("host") && names.all(is_signed) {
            return Ok(());
        }
        Err(S3Error::new(Code::AccessDenied, "The host and all x-amz- headers must be signed."))
    }
}

/// Splits it into the access key, the date and the region.
fn split_credential(credential: &str) -> Option<(&str, &str, &str)> {
    // The access key may have slashes
    let mut fields = credential.rsplitn(5, '/');
    let end = (fields.next()?, fields.next()?);
    let (region, date, access_key) = (fields.next()?, fields.next()?, fields.next()?);
    (end == ("aws4_request", "s3") && date.len() == 8).then_some((access_key, date, region))
}

/// Returns what the client says about the body, which is a part of what it signs.
fn content_header<'a>(
    query: &'a Query,
    headers: &'a HeaderMap,
    is_presigned: bool,
) -> Result<&'a str, S3Error> {
    match headers.get("x-amz-content-sha256") {
        Some(content) => content.to_str().map_err(|_| Content::wrong()),
        None if is_presigned => Ok(query.get("X-Amz-Content-Sha256").unwrap_or(Content::UNSIGNED)),
        None => Err(S3Error::new(Code::InvalidRequest, "The request needs an x-amz-content-sha256 header.")),
    }
}

fn other_algorithm() -> S3Error {
    S3Error::new(
        Code::InvalidRequest,
        format!("This way of signing is not supported. Please use {ALGORITHM}."),
    )
}

#[cfg(test)]
#[path = "tests/auth.rs"]
mod tests;
