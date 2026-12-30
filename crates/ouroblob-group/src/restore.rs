use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use crate::error::Error;
use crate::restorer::Restorer;
use crate::scheme::Scheme;
use crate::volume_source::VolumeSource;

/// How long to wait for the next piece before one more volume is read, too.
const PATIENCE: Duration = Duration::from_millis(500);
/// How long a piece may take. A node that doesn't answer may never do so.
const LIMIT: Duration = Duration::from_secs(10);

/// Computes a range of the volume `lost` from the same range of others.
///
/// It reads as many volumes as there are with data, at the same time. If one fails or
/// is slow, it goes on with another one. All pieces are in memory, so the range should
/// be no longer than some MiB. Behind the end of the volume there are zeros.
///
/// # Errors
///
/// - [`Error::NotEnough`] when too few other volumes can be read within some seconds.
/// - [`Error::InvalidArgument`] when there is no such volume, or the range is wrong.
pub async fn restore<S: VolumeSource>(
    source: &S,
    scheme: Scheme,
    lost: usize,
    range: Range<u64>,
) -> Result<Vec<u8>, Error> {
    if lost >= scheme.volumes() {
        return Err(Error::invalid("the group has no such volume"));
    }
    let len = range.end.checked_sub(range.start).and_then(|len| usize::try_from(len).ok());
    let len = len.ok_or_else(|| Error::invalid("the range ends before it starts, or is too long"))?;
    let needed = scheme.data();
    // Those with data first, and then the first one with parity, as that is the fastest
    let mut others = (0..scheme.volumes()).filter(|volume| *volume != lost);
    let mut reads = FuturesUnordered::new();
    let mut pieces: Vec<(usize, Bytes)> = Vec::with_capacity(needed);
    let mut reason = String::new();
    let mut is_slow = false;
    while pieces.len() < needed {
        while pieces.len() + reads.len() < needed || std::mem::take(&mut is_slow) {
            let Some(volume) = others.next() else { break };
            let read = timeout(LIMIT, source.read(volume, range.clone()));
            reads.push(async move { (volume, read.await) });
        }
        let next = match timeout(PATIENCE, reads.next()).await {
            Ok(next) => next,
            Err(_) => {
                is_slow = true;
                continue;
            }
        };
        match next {
            Some((volume, Ok(Ok(piece)))) if piece.len() == len => pieces.push((volume, piece)),
            Some((volume, Ok(Ok(_)))) => reason = format!("volume {volume} gave a piece of another length"),
            Some((volume, Ok(Err(error)))) => reason = format!("volume {volume}: {error}"),
            Some((volume, Err(_))) => reason = format!("volume {volume}: no answer"),
            None => return Err(Error::NotEnough { read: pieces.len(), needed, reason }),
        }
    }
    let (volumes, pieces): (Vec<_>, Vec<_>) = pieces.into_iter().unzip();
    let pieces: Vec<&[u8]> = pieces.iter().map(|piece| &piece[..]).collect();
    Restorer::new(scheme, lost, &volumes)?.restore(&pieces, len)
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/restore.rs"]
mod tests;
