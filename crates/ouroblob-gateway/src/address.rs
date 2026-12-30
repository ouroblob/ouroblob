use std::net::Ipv4Addr;

use crate::s3_error::Code;
use crate::s3_error::S3Error;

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
        if !is_bucket_name(bucket) {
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

fn is_bucket_name(name: &str) -> bool {
    let is_plain = |character: char| character.is_ascii_lowercase() || character.is_ascii_digit();
    (3..=63).contains(&name.len())
        && name.starts_with(is_plain)
        && name.ends_with(is_plain)
        && name.chars().all(|character| is_plain(character) || "-.".contains(character))
        && !name.contains("..")
        && name.parse::<Ipv4Addr>().is_err()
}

#[cfg(test)]
#[path = "tests/address.rs"]
mod tests;
