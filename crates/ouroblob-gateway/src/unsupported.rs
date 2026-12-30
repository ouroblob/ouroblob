use hyper::HeaderMap;
use hyper::StatusCode;

use crate::answer;
use crate::answer::Answer;
use crate::encoding::Query;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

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
    let is_harmless = |name: &str| name == "x-id" || name.to_ascii_lowercase().starts_with("x-amz-");
    match query.iter().find(|(name, _)| *name != "versionId" && !is_harmless(name)) {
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
