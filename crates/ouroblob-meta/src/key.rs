//! The keys of the records.

use ouroblob_types::Uuid;

/// Holds the last shelf id that was given out.
pub(crate) const SHELF_SEQUENCE: &str = "shelf:sequence";

/// Holds a registered shelf.
pub(crate) fn shelf(uuid: Uuid) -> String {
    format!("shelf:{uuid}")
}
