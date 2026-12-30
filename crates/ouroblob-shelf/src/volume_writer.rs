use std::cell::RefCell;
use std::collections::VecDeque;

use bytes::Bytes;
use futures_channel::oneshot;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::ChunkHeader;
use crate::chunk::chunk_size;
use crate::clock::now_ms;
use crate::error::Error;
use crate::format::PAGE;

/// A batch takes no more chunks once it has this many bytes.
const BATCH: usize = 16 * 1024 * 1024;

type Answer<T> = oneshot::Sender<Result<T, Error>>;

/// Everything that changes the file of a volume.
#[derive(Debug)]
pub(crate) struct Writer {
    shelf: ShelfId,
    uuid: Uuid,
    id: VolumeId,
    // Never borrowed across an await
    state: RefCell<State>,
}

#[derive(Debug)]
struct State {
    writes: VecDeque<Write>,
    /// The page where the next batch starts. The system has all before it.
    end: u64,
}

#[derive(Debug)]
struct Write {
    owner: Bytes,
    data: Bytes,
    data_crc: u32,
    block_crcs: Vec<u32>,
    answer: Answer<Offset>,
}

/// Chunks that are written together, on pages of their own.
struct Batch {
    start: u64,
    buf: Vec<u8>,
    answers: Vec<(Answer<Offset>, Offset)>,
}

impl Writer {
    /// Takes the next writes, and leaves out those that nobody waits for.
    fn next_batch(&self) -> Option<Batch> {
        let mut state = self.state.borrow_mut();
        let mut size = 0;
        let mut writes = Vec::new();
        while size < BATCH
            && let Some(write) = state.writes.pop_front()
        {
            if !write.answer.is_canceled() {
                size += chunk_size(write.data.len(), write.owner.len());
                writes.push(write);
            }
        }
        if writes.is_empty() {
            return None;
        }

        let start = state.end;
        let written_ms = now_ms();
        let mut buf = Vec::with_capacity(size.next_multiple_of(PAGE));
        let mut answers = Vec::with_capacity(writes.len());
        for write in writes {
            let position = start + buf.len() as u64;
            let header = ChunkHeader {
                first_of_batch: buf.is_empty(),
                owner_len: u16::try_from(write.owner.len()).expect("checked in write"),
                shelf: self.uuid,
                volume: self.id,
                position,
                written_ms,
                data_len: u32::try_from(write.data.len()).expect("checked in write"),
                data_crc: write.data_crc,
                owner_crc: crc32c::crc32c(&write.owner),
            };
            let chunk_end = buf.len() + chunk_size(write.data.len(), write.owner.len());
            buf.extend_from_slice(&header.encode());
            for crc in &write.block_crcs {
                buf.extend_from_slice(&crc.to_le_bytes());
            }
            buf.extend_from_slice(&write.data);
            buf.extend_from_slice(&write.owner);
            buf.resize(chunk_end, 0);
            answers.push((write.answer, Offset { shelf: self.shelf, volume: self.id, position }));
        }
        buf.resize(buf.len().next_multiple_of(PAGE), 0);
        Some(Batch { start, buf, answers })
    }
}
