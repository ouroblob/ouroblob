//! The cluster state of ouroblob, as a node sees it: which shelves there are,
//! and which node has each of them now.

mod error;
mod meta;
mod record;

pub use error::Error;
pub use meta::Meta;
pub use record::NewShelf;
pub use record::ShelfRecord;
pub use record::ShelfState;
