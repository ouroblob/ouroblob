use std::cell::Cell;
use std::cell::RefCell;
use std::iter;
use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::Shared;
use futures_util::future::join_all;
use futures_util::future::try_join;
use futures_util::lock::Mutex;
use futures_util::stream;
use futures_util::stream::Stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Read;
use ouroblob_group::ReplicaVolumes;
use ouroblob_group::Scheme;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_proto::replica::VolumeId;
use ouroblob_shelf::ChunkRange;
use ouroblob_types::Offset;

use crate::objects::Client;

/// How much is restored at once. Readers share such pieces.
const PIECE: u64 = 1 << 20;
/// Pieces start and end at multiples of this, as nothing smaller can be checked.
const BLOCK: u64 = 64 << 10;
/// How many pieces are restored at the same time for one read.
const AT_ONCE: usize = 8;
/// How long a piece stays in memory for others who want it.
const KEEP: Duration = Duration::from_secs(10);
/// How often to look whether others need its room.
const LOOK_EVERY: Duration = Duration::from_millis(500);

/// The pieces of lost chunks that are being restored, or were a moment ago.
#[derive(Debug, Default)]
pub(crate) struct Restores {
    pieces: RefCell<Vec<Piece>>,
    last_number: Cell<u64>,
    /// Whoever has this goes on although the budget is used up.
    alone: Mutex<()>,
}

#[derive(Debug)]
struct Piece {
    number: u64,
    offset: Offset,
    crc32c: u32,
    /// Which bytes of the data of the chunk it has.
    range: Range<u64>,
    data: Shared<oneshot::Receiver<Option<Bytes>>>,
    /// Each reader who waits has a clone.
    readers: Rc<()>,
}

/// Forgets a piece when it is dropped.
struct Forget(Rc<Restores>, u64);

impl Drop for Forget {
    fn drop(&mut self) {
        self.0.pieces.borrow_mut().retain(|piece| piece.number != self.1);
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Client<C, K> {
    /// Restores a range of a chunk from the group that has one of its copies. Returns it in
    /// pieces, or nothing instead of one that can't be restored now.
    ///
    /// It reads little more than the range from each volume that it takes. What somebody else
    /// restores at the moment, or has a moment ago, is not restored again.
    pub(crate) fn chunk_restore(
        &self,
        chunk: &Chunk,
        range: Range<u64>,
    ) -> impl Stream<Item = Option<Bytes>> {
        let mut start = range.start;
        let ranges = iter::from_fn(move || {
            let from = start;
            start = range.end.min((from / PIECE + 1) * PIECE);
            (from < range.end).then_some(from..start)
        });
        let find = move |range: Range<u64>| async move {
            let offset = *chunk.offsets.first()?;
            let known = self.restores.pieces.borrow().iter().find_map(|piece| {
                let is_it = (piece.offset, piece.crc32c) == (offset, chunk.crc32c)
                    && piece.range.start <= range.start
                    && range.end <= piece.range.end;
                is_it.then(|| (piece.range.start, piece.data.clone(), piece.readers.clone()))
            });
            let (start, data, _reader) = match known {
                Some(known) => known,
                None => {
                    let start = range.start / BLOCK * BLOCK;
                    let blocks = start..range.end.next_multiple_of(BLOCK).min(chunk.length);
                    // In a task of its own, so that it doesn't matter which of its readers go on
                    let (sender, data) = oneshot::channel();
                    let data = data.shared();
                    let number = self.restores.last_number.get() + 1;
                    self.restores.last_number.set(number);
                    let readers = Rc::new(());
                    let has_readers = Rc::downgrade(&readers);
                    let piece = Piece {
                        number,
                        offset,
                        crc32c: chunk.crc32c,
                        range: blocks.clone(),
                        data: data.clone(),
                        readers: readers.clone(),
                    };
                    self.restores.pieces.borrow_mut().push(piece);
                    let (client, chunk) = (self.clone(), chunk.clone());
                    let task = async move {
                        // Also if it panics
                        let _forget = Forget(client.restores.clone(), number);
                        let restored = async {
                            let part = ChunkRange::new(chunk.length, blocks)?;
                            for offset in &chunk.offsets {
                                let group = client
                                    .catalog
                                    .group_find(offset.shelf, offset.volume, Read::Cached)
                                    .await;
                                let Ok(Some(group)) = group else { continue };
                                let Ok(scheme) = Scheme::new(group.data.len(), group.parity.len()) else {
                                    continue;
                                };
                                let Some(number) = group.number_of(offset.shelf, offset.volume) else {
                                    continue;
                                };
                                let Some(volume) = group.data.get(number) else { continue };
                                let is_inside = offset.position.checked_add(part.data().end);
                                if is_inside.is_none_or(|end| end > volume.length) {
                                    continue;
                                }
                                let place = |part: Range<u64>| {
                                    offset.position + part.start..offset.position + part.end
                                };
                                let (head, data) = (place(part.head()), place(part.data()));
                                // The same bytes of each volume that it takes, and the result. While the
                                // budget is used up, they are restored one after the other
                                let needed = (data.end - data.start) * (scheme.data() as u64 + 1);
                                let (mut buffers, _alone) = match client.buffers.try_take(needed) {
                                    Some(buffers) => (buffers, None),
                                    None => {
                                        let alone = client.restores.alone.lock().await;
                                        (client.buffers.take(needed), Some(alone))
                                    }
                                };
                                let places = group.volumes().map(async |volume| {
                                    let id =
                                        VolumeId { shelf: volume.shelf.get(), volume: volume.volume.get() };
                                    Some((client.nodes.replica_of(volume.shelf).await?, id))
                                });
                                let places = join_all(places).await;
                                let others = (0..scheme.volumes()).filter(|other| *other != number);
                                for without in iter::once(None).chain(others.map(Some)) {
                                    // Others may wait for the budget, also since before this began
                                    if has_readers.strong_count() <= 1 {
                                        return None;
                                    }
                                    let mut places = places.clone();
                                    if let Some(without) = without {
                                        places[without] = None;
                                    }
                                    let volumes = ReplicaVolumes::new(places);
                                    // Too few may be left without this one, but not without another one
                                    // that is away
                                    let head = restore(&volumes, scheme, number, head.clone());
                                    let data = restore(&volumes, scheme, number, data.clone());
                                    let Ok((head, data)) = try_join(head, data).await else { continue };
                                    // If its CRCs are wrong, one of the volumes is damaged, and nobody
                                    // knows which. It may also be another chunk, if a disk was put back to
                                    // an older state
                                    let checked =
                                        part.check((*offset, None), chunk.crc32c, &head, &data.into());
                                    if let Ok(data) = checked {
                                        buffers.shrink(needed - data.len() as u64);
                                        return Some((data, buffers));
                                    }
                                }
                            }
                            None
                        };
                        let (data, buffers) = restored.await.unzip();
                        // It is fine if nobody wants it any more
                        _ = sender.send(data);
                        // While there is little room, only those have it who wait for it now
                        let mut left = if buffers.is_some() { KEEP } else { Duration::ZERO };
                        while !left.is_zero() && client.buffers.used() <= client.buffers.limit() / 2 {
                            sleep(LOOK_EVERY).await;
                            left = left.saturating_sub(LOOK_EVERY);
                        }
                    };
                    spawn(task).detach();
                    (start, data, readers)
                }
            };
            // If it was dropped, the runtime ends
            let data = data.await.ok()??;
            // By its full name, as compio adds a method that hides it
            Some(Bytes::slice(&data, (range.start - start) as usize..(range.end - start) as usize))
        };
        stream::iter(ranges).map(find).buffered(AT_ONCE)
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/restores.rs"]
mod tests;
