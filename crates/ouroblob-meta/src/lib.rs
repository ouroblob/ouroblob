//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

#[allow(dead_code, reason = "the stores need it")]
mod encoding;
mod error;
#[allow(dead_code, reason = "the stores need it")]
mod key;
mod meta;
mod record;

pub use error::Error;
pub use meta::Meta;
pub use record::NewShelf;
pub use record::ShelfRecord;
pub use record::ShelfState;
