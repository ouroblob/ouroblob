use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::mpsc;
use futures_util::StreamExt;
use grpc_compio::Code;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;

use crate::Error;
use crate::buffer_budget::Buffers;
use crate::chunk_restore::chunk_restore;
use crate::copy_reader::copy_read;
use crate::health::Health;
use crate::nodes::Nodes;
use crate::read_plan::PlannedRead;

/// How often to try all copies of a chunk.
const ROUNDS: u32 = 4;
/// How long to wait after the first round, and twice as long after each next one.
const PAUSE: Duration = Duration::from_millis(200);

/// Reads some bytes of a chunk, as a task of its own.
#[derive(Debug)]
pub(crate) struct ChunkReader {
    pieces: mpsc::UnboundedReceiver<Result<Bytes, Error>>,
    /// What the bytes take that nobody has taken yet.
    buffers: Buffers,
    _task: JoinHandle<()>,
}

impl ChunkReader {
    pub(crate) fn start<C: Catalog + 'static, K: Cluster + 'static>(
        catalog: Rc<C>,
        nodes: Rc<Nodes<K>>,
        read: PlannedRead,
        buffers: Buffers,
    ) -> Self {
        let (sender, pieces) = mpsc::unbounded();
        let task = spawn(async move {
            if let Err(error) = chunk_read(&*catalog, &nodes, read, &sender).await {
                // It is fine if nobody wants to know
                _ = sender.unbounded_send(Err(error));
            }
        });
        Self { pieces, buffers, _task: task }
    }

    /// Returns the next bytes, or nothing after the last ones.
    pub(crate) async fn next(&mut self) -> Result<Option<Bytes>, Error> {
        let piece = self.pieces.next().await.transpose()?;
        self.buffers.shrink(piece.as_ref().map_or(0, |piece| piece.len() as u64));
        Ok(piece)
    }
}

/// Tries one copy after the other, each from where the one before has stopped. If none
/// is left, it looks where the copies are now, restores the chunk if it is in a group, and
/// tries again.
async fn chunk_read<C: Catalog, K: Cluster>(
    catalog: &C,
    nodes: &Nodes<K>,
    read: PlannedRead,
    pieces: &mpsc::UnboundedSender<Result<Bytes, Error>>,
) -> Result<(), Error> {
    let PlannedRead { source, index, mut chunk, mut range } = read;
    let mut error = Error::Unreadable { reason: None };
    for round in 0..ROUNDS {
        if round > 0 {
            sleep(PAUSE * 2_u32.pow(round - 1)).await;
        }
        let copies = nodes.copies(&chunk.offsets).await.unwrap_or_else(|failure| {
            error = failure.into();
            Vec::new()
        });
        let mut missing = 0;
        for (node, offset) in copies {
            let Err(status) = copy_read(&node.client, offset, chunk.crc32c, &mut range, pieces).await else {
                return Ok(());
            };
            match status.code() {
                Code::NotFound => missing += 1,
                Code::DeadlineExceeded => nodes.note(node.id, Health::Silent),
                Code::Unavailable => nodes.note(node.id, Health::Failed),
                _ => {}
            }
            error = Error::Unreadable { reason: Some(status) };
        }
        let is_gone = missing == chunk.offsets.len();
        // If the catalog fails, the copies may still be where they were
        if let Ok(now) = source.chunks(catalog, Read::Fresh).await {
            match now.and_then(|chunks| chunks.into_iter().nth(index)) {
                Some(now) if now != chunk => chunk = now,
                None if is_gone => return Err(Error::Gone),
                // Others can look somewhere else
                _ if round == 0 || is_gone => {
                    if let Some(data) = chunk_restore(catalog, nodes, &chunk).await {
                        // It is fine if nobody wants it any more
                        _ = pieces.unbounded_send(Ok(data.slice(range.start as usize..range.end as usize)));
                        return Ok(());
                    }
                    if is_gone {
                        // Waiting doesn't bring it back
                        break;
                    }
                }
                _ => {}
            }
        }
    }
    Err(error)
}
