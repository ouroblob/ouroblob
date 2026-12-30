use hyper::HeaderMap;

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
            let message = "Access control lists are not supported.";
            return Err(S3Error::new(Code::AccessControlListNotSupported, message));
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

/// Refuses a request if its query asks for something that isn't known: it may be about
/// a part or a setting of an object, and not about the object.
pub(crate) fn check_query(query: &Query) -> Result<(), S3Error> {
    let is_harmless = |name: &str| name == "x-id" || name.to_ascii_lowercase().starts_with("x-amz-");
    match query.iter().find(|(name, _)| !is_harmless(name)) {
        None | Some(("versionId", "null")) => Ok(()),
        Some(("versionId", _)) => Err(S3Error::new(Code::NoSuchVersion, "The version does not exist.")),
        Some((name, _)) => Err(S3Error::not_implemented(&format!("The query parameter {name}"))),
    }
}
