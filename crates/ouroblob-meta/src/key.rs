//! The keys of the records. Ids in them have 20 digits, so that they sort
//! like the numbers.

use ouroblob_types::Uuid;

/// Holds the last shelf id that was given out.
pub(crate) const SHELF_SEQUENCE: &str = "shelf:sequence";

/// Holds a registered shelf.
pub(crate) fn shelf(uuid: Uuid) -> String {
    format!("shelf:{uuid}")
}

/// Writes an id with 20 digits, as many as the largest one has.
#[cfg_attr(compio_sim, allow(dead_code, reason = "only Oxia needs it so far"))]
pub(crate) fn digits(id: u64) -> String {
    format!("{id:020}")
}
