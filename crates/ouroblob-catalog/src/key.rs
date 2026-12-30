//! The keys of the records, and the names in them.
//!
//! What is in a bucket has its id in the key. So nothing is ever in another bucket that
//! gets the same name later.
//!
//! A name in a key has `.` 0x01 for `.` and `.` 0x02 for `/`. The order of the
//! bytes stays the same, and no `/` is left, whose number would come first in the
//! order of Oxia.

use ouroblob_types::Uuid;

use crate::Error;

/// The keys of all buckets start with it, and no others.
pub(crate) const BUCKETS: &str = "bucket:";
/// The keys of all parts start with it, and no others.
pub(crate) const PARTS: &str = "part:";
/// The keys of all objects start with it, and no others.
pub(crate) const OBJECTS: &str = "object:";
/// The keys of all uploads start with it, and no others.
pub(crate) const UPLOADS: &str = "upload:";
/// How many bytes the name of an object can have.
const MAX_NAME: usize = 1024;
/// The largest number that a part can have.
const MAX_PART: u32 = 10_000;

pub(crate) fn bucket(bucket: &str) -> Result<String, Error> {
    check_bucket(bucket)?;
    Ok(format!("{BUCKETS}{bucket}"))
}

/// Returns what the keys of all objects in a bucket start with.
pub(crate) fn objects(bucket: Uuid) -> String {
    format!("{OBJECTS}{bucket}:")
}

pub(crate) fn object(bucket: Uuid, name: &str) -> Result<String, Error> {
    check_name(name)?;
    Ok(objects(bucket) + &encode_name(name))
}

/// Returns what the keys of all uploads in a bucket start with.
pub(crate) fn uploads(bucket: Uuid) -> String {
    format!("{UPLOADS}{bucket}:")
}

/// Returns the key of an upload of the object with this key.
pub(crate) fn upload(object: &str, id: Uuid) -> String {
    format!("{UPLOADS}{}:{id}", &object[OBJECTS.len()..])
}

/// Returns what the keys of all parts of an upload start with.
pub(crate) fn parts(upload: Uuid) -> String {
    format!("{PARTS}{upload}:")
}

pub(crate) fn part(upload: Uuid, number: u32) -> Result<String, Error> {
    if !(1..=MAX_PART).contains(&number) {
        return Err(Error::InvalidPartNumber { number });
    }
    Ok(format!("{PARTS}{upload}:{number:05}"))
}

/// Reads the key of a part.
pub(crate) fn parse_part(key: &str) -> Option<(Uuid, u32)> {
    let (upload, number) = key.strip_prefix(PARTS)?.split_once(':')?;
    let (upload, number) = (upload.parse().ok()?, number.parse().ok()?);
    part(upload, number).is_ok_and(|same| same == key).then_some((upload, number))
}

/// Reads the key of an object.
pub(crate) fn parse_object(key: &str) -> Option<(Uuid, String)> {
    let (bucket, name) = key.strip_prefix(OBJECTS)?.split_once(':')?;
    let (bucket, name) = (bucket.parse().ok()?, decode_name(name));
    object(bucket, &name).is_ok_and(|same| same == key).then_some((bucket, name))
}

/// Returns the id of the bucket in a key that starts with `all`, which is [`OBJECTS`] or
/// [`UPLOADS`].
pub(crate) fn bucket_of(all: &str, key: &str) -> Option<Uuid> {
    key.strip_prefix(all)?.split_once(':')?.0.parse().ok()
}

/// Reads the key of an upload in the bucket.
pub(crate) fn parse_upload(bucket: Uuid, key: &str) -> Option<(String, Uuid)> {
    // The name may have more of these
    let (name, id) = key.strip_prefix(&uploads(bucket))?.rsplit_once(':')?;
    Some((decode_name(name), id.parse().ok()?))
}

pub(crate) fn encode_name(name: &str) -> String {
    name.replace('.', ".\u{1}").replace('/', ".\u{2}")
}

pub(crate) fn decode_name(name: &str) -> String {
    // A `.` always has one of the two after it, so nothing else can match
    name.replace(".\u{2}", "/").replace(".\u{1}", ".")
}

/// Returns the first text after all those that start with `prefix`, which isn't
/// empty and doesn't start with the last character there is.
pub(crate) fn after(prefix: &str) -> String {
    let mut text = prefix.to_owned();
    while let Some(last) = text.pop() {
        // Characters are in the order of their bytes. Some numbers are none
        if let Some(next) = (last..=char::MAX).nth(1) {
            text.push(next);
            break;
        }
    }
    text
}

/// Checks the name of an object.
pub(crate) fn check_name(name: &str) -> Result<(), Error> {
    let length = name.len();
    if (1..=MAX_NAME).contains(&length) { Ok(()) } else { Err(Error::InvalidObjectName { length }) }
}

/// Checks the rules of S3 for new buckets, so there is no `:` and no `/`.
fn check_bucket(name: &str) -> Result<(), Error> {
    let end = |byte: Option<&u8>| byte.is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit());
    let bytes = name.as_bytes();
    let valid = (3..=63).contains(&name.len())
        && bytes.iter().all(|byte| end(Some(byte)) || matches!(byte, b'.' | b'-'))
        && end(bytes.first())
        && end(bytes.last())
        && !name.contains("..")
        && name.parse::<std::net::Ipv4Addr>().is_err();
    if valid { Ok(()) } else { Err(Error::InvalidBucketName { name: name.to_owned() }) }
}

#[cfg(test)]
#[path = "tests/key.rs"]
mod tests;
