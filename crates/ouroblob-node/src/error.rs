/// Why a node, or one of its shelves, can't be used.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The cluster state can't be read or written, or says no.
    #[error(transparent)]
    Meta(#[from] ouroblob_meta::Error),
    /// The shelf can't be opened.
    #[error(transparent)]
    Shelf(#[from] ouroblob_shelf::Error),
}
