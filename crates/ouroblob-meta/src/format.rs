//! What a program does with records that a newer one has written.
//!
//! - Fields that it doesn't know stay when it writes a record again, but not those inside of
//!   other fields.
//! - It refuses a record that says that it has a higher format: one that would be read wrongly
//!   without what is new in it.
//! - It doesn't start if the config says that the whole cluster has a higher one.

use prost::Message;
use prost::encoding::DecodeContext;
use prost::encoding::WireType;
use prost::encoding::decode_key;
use prost::encoding::decode_varint;
use prost::encoding::skip_field;

use crate::Error;
use crate::encoding::invalid;

/// The highest format that this version of the program can read.
pub(crate) const FORMAT: u32 = 1;

/// The number of the field with the format of a record, in all records. Without it, every
/// version can read the record.
const FORMAT_FIELD: u32 = 100;

/// Reads a record, unless it needs a newer version of the program.
///
/// # Errors
///
/// When it is damaged, or has a higher format.
pub fn read_record<M: Message + Default>(key: &str, value: &[u8]) -> Result<M, Error> {
    for (number, field) in Fields(value) {
        if number != FORMAT_FIELD {
            continue;
        }
        let mut field = field;
        let format = match decode_key(&mut field) {
            Ok((_, WireType::Varint)) => decode_varint(&mut field).unwrap_or(u64::MAX),
            _ => u64::MAX,
        };
        if format > FORMAT.into() {
            let reason = format!("it has format {format}, and this version of ouroblob knows only {FORMAT}");
            return Err(invalid(key, reason));
        }
    }
    M::decode(value).map_err(|error| invalid(key, error.to_string()))
}

/// Adds the fields of a record that this version of the program doesn't know to `value`, which
/// takes the place of `old`. Otherwise it would delete what a newer one has written.
pub fn keep_unknown<M: Message + Default>(mut value: Vec<u8>, old: &[u8]) -> Vec<u8> {
    for (_, field) in Fields(old) {
        // Nothing is left of what it doesn't know. What it knows was never written if it is empty
        if M::decode(field).is_ok_and(|known| known.encoded_len() == 0) {
            value.extend_from_slice(field);
        }
    }
    value
}

/// The fields of a message: the number of each, and all of its bytes. It ends where something
/// is damaged.
struct Fields<'a>(&'a [u8]);

impl<'a> Iterator for Fields<'a> {
    type Item = (u32, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let mut rest = self.0;
        let (number, kind) = decode_key(&mut rest).ok()?;
        skip_field(kind, number, &mut rest, DecodeContext::default()).ok()?;
        let field = &self.0[..self.0.len() - rest.len()];
        self.0 = rest;
        Some((number, field))
    }
}

#[cfg(test)]
#[path = "tests/format.rs"]
mod tests;
