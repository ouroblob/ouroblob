use hyper::HeaderMap;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;

use crate::encoding::Query;
use crate::s3_error::S3Error;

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
const KNOWN: [&str; 30] = [
    "acl",
    "bucket-object-lock-enabled",
    "checksum-",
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
    "sdk-checksum-algorithm",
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
        if OF_SIGNATURE.contains(&short) {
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

/// Refuses headers in the query of any other request, as they would mean nothing.
pub(crate) fn refuse_headers(query: &Query) -> Result<(), S3Error> {
    match query.iter().find(|(name, _)| amz_name(name).is_some()) {
        None => Ok(()),
        Some((name, _)) => {
            Err(S3Error::invalid_argument(format!("{name} can only be in the query of a presigned URL.")))
        }
    }
}

/// Returns a name without the prefix, if it has it.
fn amz_name(name: &str) -> Option<&str> {
    let (prefix, rest) = name.split_at_checked(PREFIX.len())?;
    prefix.eq_ignore_ascii_case(PREFIX).then_some(rest)
}

#[cfg(test)]
#[path = "tests/presigned.rs"]
mod tests;
