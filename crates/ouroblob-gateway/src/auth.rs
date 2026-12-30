use std::collections::HashMap;
use std::fmt;
use std::time::Duration;
use std::time::SystemTime;

use hmac::Hmac;
use hmac::Mac;
use hyper::HeaderMap;
use hyper::Method;
use hyper::header::AUTHORIZATION;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use sha2::Digest;
use sha2::Sha256;

use crate::AccessKey;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::encoding::Query;
use crate::encoding::encode_path;
use crate::encoding::encode_query;
use crate::encoding::hex;
use crate::encoding::parse_basic;
use crate::encoding::unhex;

/// How wrong the clock of a client may be.
const MAX_SKEW: Duration = Duration::from_secs(15 * 60);
/// The longest that a presigned URL can be valid, in seconds: a week.
const MAX_EXPIRES: u64 = 7 * 24 * 60 * 60;

/// Who may use the gateway, by their access keys.
pub(crate) struct Keys(HashMap<String, AccessKey>);

/// Without the secrets.
impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keys").finish_non_exhaustive()
    }
}

/// What the signature of a request says.
#[derive(Debug)]
pub(crate) struct Access<'a> {
    /// Whose signature it is.
    pub(crate) key: &'a AccessKey,
    /// The region that the client believes to talk to. Any is fine.
    pub(crate) region: String,
    pub(crate) content: Content,
    /// Whether the signature is in the URL.
    pub(crate) is_presigned: bool,
}

impl Keys {
    pub(crate) fn new(keys: Vec<AccessKey>) -> Self {
        Self(keys.into_iter().map(|key| (key.access_key.clone(), key)).collect())
    }

    /// Checks that a request is signed by one of the keys, not too long ago. `path` is
    /// decoded.
    pub(crate) fn check<'a>(
        &'a self,
        method: &Method,
        path: &str,
        query: &Query,
        headers: &HeaderMap,
        now: SystemTime,
    ) -> Result<Access<'a>, S3Error> {
        let other_algorithm = || {
            let message = format!("This way of signing is not supported. Please use {ALGORITHM}.");
            S3Error::new(Code::InvalidRequest, message)
        };
        let denied = |message| S3Error::new(Code::AccessDenied, message);

        // The signature is in the URL or in a header. Only in the URL it says for how long it
        // is valid
        let is_presigned = query.has("X-Amz-Algorithm") || query.has(SIGNATURE_PARAMETER);
        let (credential, time, signed_headers, signature, expires) = match headers.get(AUTHORIZATION) {
            Some(_) if is_presigned => {
                return Err(S3Error::invalid_argument("Only one way of signing a request is allowed."));
            }
            Some(header) => {
                let header = header.to_str().unwrap_or_default();
                let fields = header.strip_prefix(ALGORITHM).ok_or_else(other_algorithm)?;
                let malformed =
                    || S3Error::new(Code::AuthorizationHeaderMalformed, "The Authorization header is wrong.");
                let field = |name: &str| {
                    let mut pairs = fields.split(',').filter_map(|field| field.trim().split_once('='));
                    pairs.find(|(found, _)| *found == name).map(|(_, value)| value).ok_or_else(malformed)
                };
                let credential = split_credential(field("Credential")?).ok_or_else(malformed)?;
                let time = headers.get("x-amz-date").and_then(|time| time.to_str().ok());
                let time = time.ok_or_else(|| denied("The request needs a valid x-amz-date header."))?;
                (credential, time, field("SignedHeaders")?, field("Signature")?, None)
            }
            None if is_presigned => {
                let wrong = |name: &str| {
                    let message = format!("The query needs a valid {name}.");
                    S3Error::new(Code::AuthorizationQueryParametersError, message)
                };
                let field = |name| query.get(name).ok_or_else(|| wrong(name));
                if field("X-Amz-Algorithm")? != ALGORITHM {
                    return Err(other_algorithm());
                }
                let name = "X-Amz-Credential";
                let credential = split_credential(field(name)?).ok_or_else(|| wrong(name))?;
                let name = "X-Amz-Expires";
                let expires = field(name)?.parse().ok().filter(|expires| (1..=MAX_EXPIRES).contains(expires));
                let (time, signed_headers) = (field("X-Amz-Date")?, field("X-Amz-SignedHeaders")?);
                let signature = field(SIGNATURE_PARAMETER)?;
                let expires = Duration::from_secs(expires.ok_or_else(|| wrong(name))?);
                (credential, time, signed_headers, signature, Some(expires))
            }
            // So clients sign with version 2
            None if query.has("AWSAccessKeyId") => return Err(other_algorithm()),
            None => return Err(denied("Access denied: the request is not signed.")),
        };
        let (access_key, date, region) = credential;

        // It is from now
        let signed_at = parse_basic(time).ok_or_else(|| denied("The date of the signature is wrong."))?;
        if !time.starts_with(date) {
            return Err(denied("The credential has another date than the signature."));
        }
        let is_early = now + MAX_SKEW < signed_at;
        match expires {
            Some(_) if is_early => return Err(denied("The request is not valid yet.")),
            Some(expires) if signed_at + expires < now => return Err(denied("The request has expired.")),
            None if is_early || signed_at + MAX_SKEW < now => {
                let message = "The time of the request is too far from the time of the server.";
                return Err(S3Error::new(Code::RequestTimeTooSkewed, message));
            }
            _ => {}
        }

        // Nobody on the way can add a header that matters
        let signed_headers: Vec<_> = signed_headers.split(';').collect();
        let is_signed = |name| signed_headers.contains(&name);
        let mut names = headers.keys().map(|name| name.as_str()).filter(|name| name.starts_with("x-amz-"));
        if !is_signed("host") || !names.all(is_signed) {
            return Err(denied("The host and all x-amz- headers must be signed."));
        }

        // The signature itself, which also covers what the client says about the body
        let unknown = || S3Error::new(Code::InvalidAccessKeyId, "The access key does not exist.");
        let key = self.0.get(access_key).ok_or_else(unknown)?;
        let signer = Signer::new(&key.secret_key, time, region);
        let content = match headers.get("x-amz-content-sha256") {
            Some(content) => content.to_str().map_err(|_| Content::wrong())?,
            None if is_presigned => query.get("X-Amz-Content-Sha256").unwrap_or(Content::UNSIGNED),
            None => {
                let message = "The request needs an x-amz-content-sha256 header.";
                return Err(S3Error::new(Code::InvalidRequest, message));
            }
        };
        let hash = hash_request(method, path, query, headers, &signed_headers, content);
        if !signer.verify(ALGORITHM, &hash, signature) {
            let message = "The signature does not match. Check your secret key and how you sign.";
            return Err(S3Error::new(Code::SignatureDoesNotMatch, message));
        }
        let content = Content::parse(content, ChunkSigner::new(signer, signature))?;
        Ok(Access { key, region: region.to_owned(), content, is_presigned })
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

/// What all signatures and their keys start with.
pub(crate) const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The query parameter that has the signature, and so isn't signed.
pub(crate) const SIGNATURE_PARAMETER: &str = "X-Amz-Signature";

/// Checks signatures of version 4: those of one key, at one time.
#[derive(Clone)]
pub(crate) struct Signer {
    key: Hmac<Sha256>,
    /// What the text to sign has after its kind: the time and the scope.
    context: String,
}

impl Signer {
    /// `time` is such as `20130524T000000Z`.
    pub(crate) fn new(secret_key: &str, time: &str, region: &str) -> Self {
        let date = time.split('T').next().unwrap_or_default();
        let mac = |key: &[u8]| Hmac::<Sha256>::new_from_slice(key).expect("a key can have any length");
        let mut key = mac(format!("AWS4{secret_key}").as_bytes());
        for text in [date, region, "s3", "aws4_request"] {
            key.update(text.as_bytes());
            key = mac(&key.finalize().into_bytes());
        }
        Self { key, context: format!("{time}\n{date}/{region}/s3/aws4_request") }
    }

    fn mac(&self, kind: &str, text: &str) -> Hmac<Sha256> {
        self.key.clone().chain_update(format!("{kind}\n{}\n{text}", self.context))
    }

    /// Signs a text of that kind.
    #[cfg(test)]
    pub(crate) fn sign(&self, kind: &str, text: &str) -> String {
        hex(self.mac(kind, text).finalize().into_bytes())
    }

    /// Whether `signature` is right for a text of that kind. How long it takes doesn't
    /// tell how much of it is right.
    pub(crate) fn verify(&self, kind: &str, text: &str, signature: &str) -> bool {
        unhex::<32>(signature).is_some_and(|signature| self.mac(kind, text).verify_slice(&signature).is_ok())
    }
}

/// Returns the hash of what a client signs of a request. `path` and `query` are
/// decoded, and `content` is what the client says about the body.
pub(crate) fn hash_request(
    method: &Method,
    path: &str,
    query: &Query,
    headers: &HeaderMap,
    signed_headers: &[&str],
    content: &str,
) -> String {
    let mut pairs: Vec<_> = (query.iter().filter(|(name, _)| *name != SIGNATURE_PARAMETER))
        .map(|(name, value)| (encode_query(name), encode_query(value)))
        .collect();
    pairs.sort();
    let pairs: Vec<_> = pairs.into_iter().map(|(name, value)| format!("{name}={value}")).collect();
    let mut hash = Sha256::new();
    hash.update(format!("{method}\n{}\n{}\n", encode_path(path), pairs.join("&")));
    for name in signed_headers {
        hash.update(format!("{name}:"));
        for (index, value) in headers.get_all(*name).iter().enumerate() {
            hash.update(if index > 0 { "," } else { "" });
            // Without spaces at the start and the end, and with one instead of several
            let words = value.as_bytes().split(|byte| *byte == b' ').filter(|word| !word.is_empty());
            hash.update(words.collect::<Vec<_>>().join(&b' '));
        }
        hash.update("\n");
    }
    hash.update(format!("\n{}\n{content}", signed_headers.join(";")));
    hex(hash.finalize())
}

/// What a signature says about the body of a request.
#[derive(Debug)]
pub(crate) enum Content {
    /// Nothing.
    Unsigned,
    /// Its hash.
    Hash([u8; 32]),
    /// It is in chunks, maybe with trailers. If the client signs them, this checks it.
    Chunks { signer: Option<ChunkSigner>, trailers: bool },
}

impl Content {
    pub(crate) const UNSIGNED: &str = "UNSIGNED-PAYLOAD";

    /// Reads what the `x-amz-content-sha256` header says.
    pub(crate) fn parse(text: &str, signer: ChunkSigner) -> Result<Self, S3Error> {
        match text {
            Self::UNSIGNED => Ok(Self::Unsigned),
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Ok(Self::Chunks { signer: None, trailers: true }),
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" => {
                Ok(Self::Chunks { signer: Some(signer), trailers: false })
            }
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => {
                Ok(Self::Chunks { signer: Some(signer), trailers: true })
            }
            _ => unhex(text).map(Self::Hash).ok_or_else(Self::wrong),
        }
    }

    /// The error when the header can't be read.
    pub(crate) fn wrong() -> S3Error {
        S3Error::invalid_argument(
            "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, STREAMING-UNSIGNED-PAYLOAD-TRAILER, \
             STREAMING-AWS4-HMAC-SHA256-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER or a SHA-256.",
        )
    }
}

/// Checks the signatures of chunks. Each covers the one before.
pub(crate) struct ChunkSigner {
    signer: Signer,
    previous: String,
}

impl ChunkSigner {
    /// `signature` is that of the request.
    pub(crate) fn new(signer: Signer, signature: &str) -> Self {
        Self { signer, previous: signature.to_owned() }
    }

    /// Whether a chunk whose data has this hash comes next.
    pub(crate) fn verify_chunk(&mut self, hash: Sha256, signature: &str) -> bool {
        let empty = hex(Sha256::digest(""));
        self.verify("AWS4-HMAC-SHA256-PAYLOAD", &format!("{empty}\n{}", hex(hash.finalize())), signature)
    }

    /// Whether these trailers come next, each written as `name:value` and a line feed.
    pub(crate) fn verify_trailers(&mut self, trailers: &str, signature: &str) -> bool {
        self.verify("AWS4-HMAC-SHA256-TRAILER", &hex(Sha256::digest(trailers)), signature)
    }

    fn verify(&mut self, kind: &str, text: &str, signature: &str) -> bool {
        let is_right = self.signer.verify(kind, &format!("{}\n{text}", self.previous), signature);
        signature.clone_into(&mut self.previous);
        is_right
    }
}

impl fmt::Debug for ChunkSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkSigner").finish_non_exhaustive()
    }
}

const PREFIX: &str = "x-amz-";

/// The parameters that are about the signature itself, without the prefix.
const OF_SIGNATURE: [&str; 8] = [
    "algorithm",
    "content-sha256",
    "credential",
    "date",
    "expires",
    "security-token",
    "signature",
    "signedheaders",
];

/// The headers that can be in a URL, without the prefix: those that do something here or
/// are refused, and those that change nothing. A `-` at the end stands for any more.
const KNOWN: [&str; 28] = [
    "acl",
    "bucket-object-lock-enabled",
    "copy-source",
    "copy-source-",
    "decoded-content-length",
    "expected-bucket-owner",
    "grant-",
    "if-match-last-modified-time",
    "if-match-size",
    "max-parts",
    "meta-",
    "metadata-directive",
    "mp-object-size",
    "object-attributes",
    "object-lock-",
    "object-ownership",
    "optional-object-attributes",
    "part-number-marker",
    "request-payer",
    "server-side-encryption",
    "server-side-encryption-",
    "source-expected-bucket-owner",
    "storage-class",
    "tagging",
    "tagging-directive",
    "trailer",
    "user-agent",
    "website-redirect-location",
];

/// What S3 ignores in a URL, as this does, by the start of the name without the prefix. The
/// AWS SDK for JavaScript signs the checksum of an empty body when it doesn't know the body.
const IGNORED: [&str; 2] = ["checksum-", "sdk-checksum-algorithm"];

/// Takes the headers out of the query of a presigned URL, and adds them to the others, as
/// they mean the same there. Refuses those that nobody knows, and those that say something
/// else than a header.
pub(crate) fn take_headers(query: &mut Query, headers: &mut HeaderMap) -> Result<(), S3Error> {
    for (name, value) in query.take_all(|name| amz_name(name).is_some()) {
        let name = name.to_ascii_lowercase();
        let short = &name[PREFIX.len()..];
        let same = |header: &HeaderValue| header.as_bytes() == value.as_bytes();
        if headers.contains_key(&name) {
            if !headers.get_all(&name).iter().all(same) {
                let message = format!("{name} is there twice, with different values.");
                return Err(S3Error::invalid_argument(message));
            }
            continue;
        }
        if OF_SIGNATURE.contains(&short) || IGNORED.into_iter().any(|start| short.starts_with(start)) {
            continue;
        }
        let is_known = |known: &str| {
            known == short || known.ends_with('-') && short.starts_with(known) && known != short
        };
        if !KNOWN.into_iter().any(is_known) {
            return Err(S3Error::not_implemented(&format!("The query parameter {name}")));
        }
        let wrong = |_| S3Error::invalid_argument(format!("The value of {name} can't be a header."));
        let value = HeaderValue::from_bytes(value.as_bytes()).map_err(wrong)?;
        let name = HeaderName::try_from(&name)
            .map_err(|_| S3Error::invalid_argument("A query parameter can't be a header."))?;
        headers.insert(name, value);
    }
    Ok(())
}

/// Returns a name without the prefix, if it has it.
pub(crate) fn amz_name(name: &str) -> Option<&str> {
    let (prefix, rest) = name.split_at_checked(PREFIX.len())?;
    prefix.eq_ignore_ascii_case(PREFIX).then_some(rest)
}

#[cfg(test)]
#[path = "tests/auth.rs"]
mod tests;
