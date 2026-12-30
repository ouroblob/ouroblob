use hyper::HeaderMap;

use crate::Part;
use crate::StoreError;
use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::sum::Sum;
use crate::xml_request::CompletedPart;

/// Checks that a part has the checksums that the client says.
pub(crate) fn check_part(completed: &CompletedPart, part: &Part) -> Result<(), S3Error> {
    let stored = part.checksum.as_deref().and_then(Sum::parse);
    if completed.sums().all(|sum| stored.as_ref() == Some(&sum)) {
        return Ok(());
    }
    Err(StoreError::NoPart.into())
}

/// Makes the checksum of an object from those of its parts, and compares it with the one
/// that the client gives in the headers. There is none if some part has none.
pub(crate) fn of_object(headers: &HeaderMap, parts: &[Part]) -> Result<Option<Sum>, S3Error> {
    let expected = Checksum::in_headers(headers)?;
    let sums = parts.iter().map(|part| Some((part.checksum.as_deref().and_then(Sum::parse)?, part.size)));
    let sums: Vec<_> = sums.collect::<Option<_>>().unwrap_or_default();
    let algorithm = sums.first().map(|(sum, _)| sum.algorithm);
    let kind = headers.get("x-amz-checksum-type").map(|kind| kind.to_str().unwrap_or_default());
    let is_composite = match (kind, &expected) {
        (None, Some(sum)) if sum.kind() == "COMPOSITE" => true,
        _ => is_composite(kind, algorithm)?,
    };
    let sum = Sum::of_parts(&sums, is_composite);
    let Some(expected) = expected else { return Ok(sum) };
    let Some(sum) = sum.filter(|sum| sum.algorithm == expected.algorithm) else {
        let message = "The parts don't have the checksum that the object should have.";
        return Err(S3Error::new(Code::InvalidRequest, message));
    };
    // Some clients leave out the number of parts
    if expected.value != sum.value && Some(expected.value.as_str()) != sum.value.split('-').next() {
        let message = format!("The {} does not match the one of the parts.", sum.algorithm.name());
        return Err(S3Error::new(Code::BadDigest, message));
    }
    Ok(Some(sum))
}

/// Whether the checksum of an object is made of those of its parts, and not of all the
/// data. `kind` is what the client wants. CRCs can be both, but for one.
pub(crate) fn is_composite(kind: Option<&str>, algorithm: Option<Algorithm>) -> Result<bool, S3Error> {
    let is_crc = algorithm.is_some_and(|algorithm| algorithm.crc().is_some());
    match kind {
        None => Ok(!is_crc),
        Some("FULL_OBJECT") if is_crc || algorithm.is_none() => Ok(false),
        Some("COMPOSITE") if algorithm != Some(Algorithm::Crc64Nvme) => Ok(true),
        _ => Err(S3Error::new(Code::InvalidRequest, "This checksum can't be of this type.")),
    }
}

#[cfg(test)]
#[path = "tests/upload_sum.rs"]
mod tests;
