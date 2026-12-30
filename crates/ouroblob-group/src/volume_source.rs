use std::error::Error;
use std::ops::Range;

use bytes::Bytes;

/// Reads the volumes of a group.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait VolumeSource {
    /// Why a volume can't be read.
    type Error: Error;

    /// Reads a range of a volume, which has its number in the [`Scheme`](crate::Scheme).
    /// Behind the end of the volume there are zeros, so the result is always as long as
    /// the range.
    ///
    /// One that takes too long only costs time as long as there are others. It is dropped
    /// when they were enough.
    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, Self::Error>;
}
