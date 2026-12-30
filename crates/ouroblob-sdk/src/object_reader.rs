use std::collections::VecDeque;
use std::iter;
use std::mem::replace;
use std::ops::Range;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio::time::timeout;
use futures_channel::mpsc;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use grpc_compio::Code;
use grpc_compio::Status;
use ouroblob_archive::Error as ArchiveError;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::PartRef;
use ouroblob_catalog::Read;
use ouroblob_group::ReplicaVolumes;
use ouroblob_group::Scheme;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::replica::VolumeId;
use ouroblob_types::Uuid;
use ouroblob_types::crc32c;

use crate::Client;
use crate::Error;
use crate::Object;
use crate::ReaderOptions;
use crate::buffer_budget::Buffers;
use crate::nodes::Health;

/// How much is read at once at first, and always at least.
const PIECE: u64 = 1 << 20;
/// How far to read ahead at first.
const MIN_AHEAD: u64 = 2 * PIECE;
/// How far to read ahead at most.
const MAX_AHEAD: u64 = 4 * MAX_CHUNK as u64;
/// How many parts to look up at once.
const LOOKUPS: usize = 128;
/// How often to try all copies of a chunk.
const ROUNDS: u32 = 4;
/// How long to wait after the first round, and twice as long after each next one.
const PAUSE: Duration = Duration::from_millis(200);
/// How long a node may take to send the next piece.
const READ_TIMEOUT: Duration = Duration::from_secs(3);

/// Reads an object, or a range of it. It goes on with the same object also if that is
/// replaced meanwhile.
#[derive(Debug)]
pub struct ObjectReader<C, K> {
    client: Client<C, K>,
    object: Object,
    /// What is still to be read, in order.
    chunks: VecDeque<PlannedRead>,
    /// The parts after them, with their chunks.
    parts: VecDeque<(ChunkSource, Vec<Chunk>, Range<u64>)>,
    reading: VecDeque<ChunkReader>,
    /// How far to read ahead now.
    ahead: u64,
    /// How many bytes the caller hasn't taken yet of what is being read, and how many it
    /// has.
    untaken: u64,
    taken: u64,
    has_failed: bool,
}

/// Some bytes of a chunk.
#[derive(Clone, Debug)]
struct PlannedRead {
    /// The record that lists the chunk, and the place of the chunk in its list.
    source: Rc<ChunkSource>,
    index: usize,
    chunk: Chunk,
    range: Range<u64>,
}

/// The record that lists a chunk.
#[derive(Clone, Debug)]
enum ChunkSource {
    /// An object that isn't from an upload.
    Object {
        bucket: Rc<str>,
        name: Rc<str>,
        /// Tells it from one that has replaced it.
        id: Uuid,
    },
    /// A part of an object.
    Part { upload: Uuid, part: PartRef },
}

/// Reads some bytes of a chunk, as a task of its own.
#[derive(Debug)]
struct ChunkReader {
    pieces: mpsc::UnboundedReceiver<Result<Bytes, Error>>,
    /// What the bytes take that nobody has taken yet.
    buffers: Buffers,
    _task: JoinHandle<()>,
}

impl<C: Catalog + 'static, K: Cluster + 'static> Client<C, K> {
    /// Opens an object, to read all of it or a range.
    ///
    /// # Errors
    ///
    /// When there is no such bucket or object, the range is outside the object, or the
    /// catalog fails.
    pub async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        options: ReaderOptions,
    ) -> Result<ObjectReader<C, K>, Error> {
        let (mut record, mut is_fresh) = (self.object_find(bucket, name, Read::Cached).await?, false);
        loop {
            let size = record.size;
            let range = match &options.range {
                None => Some(0..size),
                Some(range) => range.resolve(size),
            };
            if range.is_none() && is_fresh {
                return Err(Error::OutsideRange { size });
            }
            // What to read, or nothing if some parts are gone, as the object was replaced or
            // deleted. It looks up all parts now: their records are deleted with the object,
            // but the chunks stay for a while
            let planned = match (range, &record.contents) {
                (None, _) => None,
                (Some(range), Contents::Chunks(chunks)) => {
                    let id = record.id;
                    let source = ChunkSource::Object { bucket: bucket.into(), name: name.into(), id };
                    Some((plan(source, chunks.clone(), range), VecDeque::new()))
                }
                (Some(range), Contents::Parts { upload, parts }) => {
                    let parts: Vec<_> = cut(parts.clone(), |part| part.size, range).collect();
                    let find = async |(_, part, range)| {
                        let source = ChunkSource::Part { upload: *upload, part };
                        let chunks = source.chunks(&*self.catalog, Read::Cached).await?;
                        Ok::<_, CatalogError>(chunks.map(|chunks| (source, chunks, range)))
                    };
                    let parts: Vec<_> = stream::iter(parts).map(find).buffered(LOOKUPS).try_collect().await?;
                    let parts: Option<_> = parts.into_iter().collect();
                    parts.map(|parts| (VecDeque::new(), parts))
                }
            };
            if let Some((chunks, parts)) = planned {
                return Ok(ObjectReader {
                    client: self.clone(),
                    object: record.into(),
                    chunks,
                    parts,
                    reading: VecDeque::new(),
                    ahead: MIN_AHEAD,
                    untaken: 0,
                    taken: 0,
                    has_failed: false,
                });
            }
            // Another one is there now, or none, or only this process didn't know it
            let last = replace(&mut record, self.object_find(bucket, name, Read::Fresh).await?);
            if replace(&mut is_fresh, true) && last.id == record.id {
                return Err(Error::Gone);
            }
        }
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> ObjectReader<C, K> {
    /// Returns what is known about the whole object.
    pub fn object(&self) -> &Object {
        &self.object
    }

    /// Returns the next bytes, or nothing at the end.
    ///
    /// # Errors
    ///
    /// When no copy of the next bytes can be read, or the catalog fails. Nothing more
    /// can be read then.
    pub async fn read(&mut self) -> Result<Option<Bytes>, Error> {
        if self.has_failed {
            return Err(Error::Broken);
        }
        loop {
            self.read_ahead();
            let Some(chunk) = self.reading.front_mut() else { return Ok(None) };
            let piece = match chunk.next().now_or_never() {
                Some(piece) => piece,
                None => {
                    // The caller is faster than the nodes. One that takes little gets no
                    // more than that ahead
                    let ahead = self.ahead.max(self.taken).min(2 * self.ahead);
                    self.ahead = ahead.min(MAX_AHEAD);
                    self.read_ahead();
                    self.reading.front_mut().expect("it was there").next().await
                }
            };
            match piece {
                Ok(Some(piece)) => {
                    self.untaken -= piece.len() as u64;
                    self.taken += piece.len() as u64;
                    return Ok(Some(piece));
                }
                Ok(None) => drop(self.reading.pop_front()),
                Err(error) => {
                    self.has_failed = true;
                    return Err(error);
                }
            }
        }
    }

    /// Starts to read what comes next, as far as the budget allows it, but always one
    /// piece. Everything that is asked for is taken from the nodes at once: they share
    /// a connection with others, who would have to wait for it.
    fn read_ahead(&mut self) {
        let size = (self.ahead / 4).clamp(PIECE, MAX_CHUNK as u64);
        loop {
            while self.chunks.is_empty()
                && let Some((source, chunks, range)) = self.parts.pop_front()
            {
                self.chunks = plan(source, chunks, range);
            }
            let Some(first) = self.chunks.front_mut() else { return };
            let mut length = size.min(first.range.end - first.range.start);
            let is_needed = self.reading.is_empty();
            if !is_needed && self.untaken + length > self.ahead {
                return;
            }
            let buffers = match self.client.buffers.try_take(length) {
                Some(buffers) => buffers,
                None if is_needed => {
                    length = length.min(PIECE);
                    self.client.buffers.take(length)
                }
                None => return,
            };
            let mut read = first.clone();
            read.range.end = read.range.start + length;
            first.range.start = read.range.end;
            if first.range.is_empty() {
                self.chunks.pop_front();
            }
            let (sender, pieces) = mpsc::unbounded();
            let task = spawn(chunk_read(self.client.clone(), read, sender));
            self.reading.push_back(ChunkReader { pieces, buffers, _task: task });
            self.untaken += length;
        }
    }
}

impl ChunkReader {
    /// Returns the next bytes, or nothing after the last ones.
    async fn next(&mut self) -> Result<Option<Bytes>, Error> {
        let piece = self.pieces.next().await.transpose()?;
        self.buffers.shrink(piece.as_ref().map_or(0, |piece| piece.len() as u64));
        Ok(piece)
    }
}

impl ChunkSource {
    /// Reads the chunks that it has now, or nothing if it is gone.
    async fn chunks<C: Catalog>(&self, catalog: &C, read: Read) -> Result<Option<Vec<Chunk>>, CatalogError> {
        match self {
            Self::Object { bucket, name, id } => {
                let object = catalog.object_get(bucket, name, read).await?;
                Ok(object.filter(|object| object.id == *id).and_then(|object| match object.contents {
                    Contents::Chunks(chunks) => Some(chunks),
                    Contents::Parts { .. } => None,
                }))
            }
            Self::Part { upload, part } => {
                Ok(catalog.part_get(*upload, part, read).await?.map(|record| record.part.chunks))
            }
        }
    }
}

/// The task that reads some bytes of a chunk, and hands them on piece by piece.
///
/// It tries one copy after the other, each from where the one before has stopped. If none is
/// left, it looks where the copies are now, restores the chunk if it is in a group, and
/// tries again.
async fn chunk_read<C: Catalog, K: Cluster>(
    client: Client<C, K>,
    read: PlannedRead,
    pieces: mpsc::UnboundedSender<Result<Bytes, Error>>,
) {
    let Client { catalog, nodes, archives, .. } = client;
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
        let (mut missing, mut has_archive_failed) = (0, false);
        let on_nodes: Vec<_> = copies.iter().map(|(_, offset)| offset.shelf).collect();
        for (node, offset) in copies {
            let read = async {
                let (shelf, volume) = (offset.shelf.get(), offset.volume.get());
                let offset = ouroblob_proto::Offset { shelf, volume, position: offset.position };
                let (start, length) = (range.start, range.end - range.start);
                let request = ReadRequest { offset: Some(offset), start, length, crc32c: chunk.crc32c };
                let mut stream = in_time(pin!(node.client.read(request))).await?.into_inner();
                while !range.is_empty() {
                    let piece = in_time(pin!(stream.message())).await?;
                    let piece = piece.ok_or_else(|| Status::data_loss("the node has sent too little"))?;
                    let length = piece.data.len() as u64;
                    let fits = (1..=range.end - range.start).contains(&length);
                    if !fits || crc32c(&piece.data) != piece.crc32c {
                        return Err(Status::data_loss("the node has sent something else"));
                    }
                    range.start += length;
                    if pieces.unbounded_send(Ok(piece.data)).is_err() {
                        // Nobody wants more
                        return Ok(());
                    }
                }
                // Everything is there, but this lets the call end in order
                _ = in_time(pin!(stream.message())).await;
                Ok(())
            };
            let Err(status) = read.await else { return };
            match status.code() {
                Code::NotFound => missing += 1,
                Code::DeadlineExceeded => nodes.note(node.id, Health::Silent),
                Code::Unavailable => nodes.note(node.id, Health::Failed),
                _ => {}
            }
            error = Error::Unreadable { reason: Some(status) };
        }
        // No node has what is in an archive
        for offset in chunk.offsets.iter().filter(|offset| !on_nodes.contains(&offset.shelf)) {
            let read = Box::pin(async {
                let Some(archive) = archives.find(&*catalog, offset.shelf).await? else { return Ok(None) };
                let data = archive.chunk_read(*offset, chunk.length, chunk.crc32c, range.clone()).await?;
                Ok::<_, Error>(Some(data))
            });
            match read.await {
                Ok(Some(data)) => {
                    // It is fine if nobody wants it any more
                    _ = pieces.unbounded_send(Ok(data));
                    return;
                }
                Ok(None) => {}
                Err(failure) => {
                    missing += usize::from(matches!(failure, Error::Archive(ArchiveError::NotFound(_))));
                    has_archive_failed |= matches!(failure, Error::Archive(_));
                    error = failure;
                }
            }
        }
        let is_gone = missing == chunk.offsets.len();
        // If the catalog fails, the copies may still be where they were
        let Ok(now) = source.chunks(&*catalog, Read::Fresh).await else {
            if has_archive_failed {
                break;
            }
            continue;
        };
        match now.and_then(|chunks| chunks.into_iter().nth(index)) {
            Some(now) if now != chunk => {
                chunk = now;
                continue;
            }
            None if is_gone => {
                error = Error::Gone;
                break;
            }
            // It was tried several times already
            _ if has_archive_failed => break,
            _ => {}
        }
        // Each time, as others of the group may be back. This is rare and large, so not every
        // read has to have room for it
        let restored = Box::pin(async {
            for offset in &chunk.offsets {
                let group = catalog.group_find(offset.shelf, offset.volume, Read::Cached).await;
                let Ok(Some(group)) = group else { continue };
                let Ok(scheme) = Scheme::new(group.data.len(), group.parity.len()) else { continue };
                let Some(number) = group.number_of(offset.shelf, offset.volume) else { continue };
                let Some(volume) = group.data.get(number) else { continue };
                // Nobody knows how long the owner is that comes after the data
                let size = ouroblob_shelf::Chunk::max_size(chunk.length);
                let Some(end) = offset.position.checked_add(size) else { continue };
                let range = offset.position..end.min(volume.length);
                let places = group.volumes().map(async |volume| {
                    let id = VolumeId { shelf: volume.shelf.get(), volume: volume.volume.get() };
                    Some((nodes.replica_of(volume.shelf).await?, id))
                });
                let places = join_all(places).await;
                let others = (0..scheme.volumes()).filter(|other| *other != number);
                for without in iter::once(None).chain(others.map(Some)) {
                    let mut places = places.clone();
                    if let Some(without) = without {
                        places[without] = None;
                    }
                    let volumes = ReplicaVolumes::new(places);
                    // Too few may be left without this one, but not without another one that
                    // is away
                    let Ok(bytes) = restore(&volumes, scheme, number, range.clone()).await else {
                        continue;
                    };
                    // If its CRCs are wrong, one of the volumes is damaged, and nobody knows
                    // which
                    if let Ok(restored) = ouroblob_shelf::Chunk::parse(*offset, &bytes.into())
                        // It may be another one, if a disk was put back to an older state
                        && (restored.len, restored.crc) == (chunk.length, chunk.crc32c)
                        && restored.data.is_some()
                    {
                        return restored.data;
                    }
                }
            }
            None
        });
        if let Some(data) = restored.await {
            // It is fine if nobody wants it any more
            _ = pieces.unbounded_send(Ok(data.slice(range.start as usize..range.end as usize)));
            return;
        }
        if is_gone {
            // Waiting doesn't bring it back
            break;
        }
    }
    // It is fine if nobody wants to know
    _ = pieces.unbounded_send(Err(error));
}

/// Waits for an answer of a node, but not for too long. The answer is pinned, as it would be
/// moved, and need its room several times, on its way to where it is polled.
async fn in_time<T>(answer: Pin<&mut impl Future<Output = Result<T, Status>>>) -> Result<T, Status> {
    let too_slow = |_| Err(Status::deadline_exceeded("the node doesn't answer"));
    timeout(READ_TIMEOUT, answer).await.unwrap_or_else(too_slow)
}

fn plan(source: ChunkSource, chunks: Vec<Chunk>, range: Range<u64>) -> VecDeque<PlannedRead> {
    let source = Rc::new(source);
    let reads = cut(chunks, |chunk| chunk.length, range);
    reads.map(|(index, chunk, range)| PlannedRead { source: source.clone(), index, chunk, range }).collect()
}

/// Returns the pieces that have some of the bytes in `range`, each with its place in
/// the list and which of its own bytes these are.
fn cut<T>(
    pieces: Vec<T>,
    length: impl Fn(&T) -> u64,
    range: Range<u64>,
) -> impl Iterator<Item = (usize, T, Range<u64>)> {
    let mut end = 0;
    pieces.into_iter().enumerate().filter_map(move |(index, piece)| {
        let start = end;
        end += length(&piece);
        let (first, last) = (range.start.max(start), range.end.min(end));
        (first < last).then(|| (index, piece, first - start..last - start))
    })
}
