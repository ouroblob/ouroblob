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
use prost::encoding::encode_key;
use prost::encoding::encode_varint;
use prost::encoding::skip_field;

use crate::Error;
use crate::encoding::invalid;

/// The highest format that this version of the program can read. 0.1.0 knows only 1, and 0.2.0
/// only 2.
pub const FORMAT: u32 = 3;
/// The first format in which a shelf can be [drained](crate::ShelfState::Drained). 0.1.0 doesn't know that
/// state, and could still write to such a shelf.
pub const DRAINED_FORMAT: u32 = 2;
/// The lowest format of a cluster that this version works in. No version may be left out in an upgrade:
/// nobody has tried 0.1.0 beside this one.
#[cfg(not(compio_sim))]
pub(crate) const OLDEST_FORMAT: u32 = 2;

/// The number of the field with the format of a record, in all records. Without it, every
/// version can read the record.
const FORMAT_FIELD: u32 = 100;

/// Reads a record, unless it needs a newer version of the program.
///
/// # Errors
///
/// When it is damaged, or has a higher format.
pub fn read_record<M: Message + Default>(key: &str, value: &[u8]) -> Result<M, Error> {
    let format = format_of(value);
    if format > FORMAT.into() {
        let reason = format!("it has format {format}, and this version of ouroblob knows only {FORMAT}");
        return Err(invalid(key, reason));
    }
    M::decode(value).map_err(|error| invalid(key, error.to_string()))
}

/// Returns the format of a record. Without one, every version can read it.
fn format_of(value: &[u8]) -> u64 {
    let formats = Fields(value).filter(|(number, _)| *number == FORMAT_FIELD);
    let read = |(_, mut field): (u32, &[u8])| match decode_key(&mut field) {
        Ok((_, WireType::Varint)) => decode_varint(&mut field).unwrap_or(u64::MAX),
        _ => u64::MAX,
    };
    formats.map(read).max().unwrap_or_default()
}

/// Says that a record can only be read by versions that know this format, as others would read it
/// wrongly. A format that it has already stays if it is higher.
///
/// Nobody may write such a record before the whole cluster has the format: see
/// [`CLUSTER_FORMAT`](crate::CLUSTER_FORMAT).
pub fn with_format(mut value: Vec<u8>, format: u32) -> Vec<u8> {
    if format_of(&value) < format.into() {
        encode_key(FORMAT_FIELD, WireType::Varint, &mut value);
        encode_varint(format.into(), &mut value);
    }
    value
}

/// Adds the fields of a record that this version of the program doesn't know to `value`, which
/// takes the place of `old`. Otherwise it would delete what a newer one has written.
pub fn keep_unknown<M: Message + Default>(value: Vec<u8>, old: &[u8]) -> Vec<u8> {
    // Nothing is left of what it doesn't know. That is also so for an empty field that it does know,
    // which it never writes, but somebody else may. The last one counts, so the new ones come last
    let is_unknown = |field: &&[u8]| M::decode(*field).is_ok_and(|known| known.encoded_len() == 0);
    let mut all: Vec<u8> =
        Fields(old).map(|(_, field)| field).filter(is_unknown).flatten().copied().collect();
    all.extend(value);
    all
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
