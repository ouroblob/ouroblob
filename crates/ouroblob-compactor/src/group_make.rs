//! How new groups are made of data that is old, or in danger.

use std::cell::RefCell;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::mem;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::timeout;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::try_join_all;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Encoder;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::Node;
use ouroblob_meta::now_ms;
use ouroblob_shelf::VolumeParser;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use ouroblob_types::crc32c;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeWriter;
use crate::compactor::Rate;
use crate::free::OVERHEAD;
use crate::free::UsedChunk;
use crate::repair::check_data;
use crate::restored::PIECE;
use crate::restored::Way;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::node_pick;
use crate::watched::Watched;

/// How often to try with other nodes if one fails, or damages the new group.
pub(crate) const ATTEMPTS: u32 = 3;
/// How long a node gets no volumes of groups after it has damaged one.
const DISTRUST: Duration = Duration::from_secs(24 * 60 * 60);
/// How many records are changed at the same time.
const CHANGES: usize = 32;

/// A chunk that is in a new group, and not yet in the catalog.
struct Moved {
    owner: ChunkOwner,
    length: u64,
    old: Vec<Offset>,
    new: Offset,
}

/// How it went to move the chunks of a volume.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Moves {
    /// Whether all were moved.
    pub(crate) is_whole: bool,
    /// Whether it makes sense to try those again soon that were not.
    pub(crate) may_pass: bool,
}

impl Default for Moves {
    fn default() -> Self {
        Self { is_whole: true, may_pass: false }
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Makes groups of the sources and of the old volumes that are in none, as long as
    /// there is enough for a full one.
    pub(crate) async fn groups_make(
        &self,
        scheme: Scheme,
        mut sources: VecDeque<Source>,
    ) -> Result<(), Error> {
        sources.extend(self.old_sources());
        let full = self.options.group_volume * scheme.data() as u64;
        loop {
            self.step().await;
            if sources.iter().map(|source| source.bytes).sum::<u64>() < full {
                return Ok(());
            }
            let mut attempt = 1;
            loop {
                let limit = self.options.group_volume;
                let Some(writer) = self.group_begin(scheme, limit) else { return Ok(()) };
                match self.group_make(writer, &mut sources).await {
                    Err(error) if attempt < ATTEMPTS && error.is_of_node() => attempt += 1,
                    result => {
                        result?;
                        break;
                    }
                }
            }
        }
    }

    /// Finds nodes for a new group whose volumes get about so many bytes, if there are enough
    /// with room.
    pub(crate) fn group_begin(&self, scheme: Scheme, limit: u64) -> Option<GroupWriter<'_, Watched<N>>> {
        Some(GroupWriter::new(&self.nodes, scheme, self.pick_places(scheme, limit)?, limit))
    }

    /// Returns how large the volumes of a group must be for all that these sources have. If
    /// that is little, they are smaller rather than empty.
    pub(crate) fn limit_for(&self, scheme: Scheme, sources: &VecDeque<Source>) -> u64 {
        let bytes: u64 = sources.iter().map(|source| source.bytes).sum();
        let largest = sources.iter().map(|source| source.largest).max().unwrap_or_default();
        let share = bytes.div_ceil(scheme.data() as u64);
        // No volume can be filled to the last byte
        let most = self.options.group_volume;
        (share + share / 20 + largest).clamp(most / 256, 2 * most)
    }

    /// The old volumes in no group that have something that is used.
    fn old_sources(&self) -> Vec<Source> {
        let volumes = self.old_volumes().into_iter().filter(|volume| volume.kind == VolumeKind::Data);
        let sources = volumes.filter_map(|volume| {
            let usage = match self.known.get(volume.key)? {
                Known::Used { usage, .. } => usage,
                // Some of it may be readable
                Known::Damaged { is_unused: false, .. } if !self.is_saved(volume.key) => Usage::default(),
                _ => return None,
            };
            let Usage { unique: bytes, largest, .. } = usage;
            Some(Source { volume: volume.key, bytes, largest, restored: None })
        });
        sources.collect()
    }

    /// Makes one group of what the first sources have, and removes those that are done.
    /// Returns whether all that they have was moved. After an error, all sources are still
    /// there, and nodes that have failed are not taken again for a while.
    pub(crate) async fn group_make(
        &self,
        writer: GroupWriter<'_, Watched<N>>,
        sources: &mut VecDeque<Source>,
    ) -> Result<bool, Error> {
        let mut done = Vec::new();
        let result = self.group_write(writer, sources, &mut done).await;
        if result.is_err() {
            done.into_iter().rev().for_each(|(source, _)| sources.push_front(source));
        }
        // Only what was just written is checked like that
        if let Err(Error::Damaged { volume, .. }) = &result
            && let Some(node) = self.view().shelves.get(&volume.shelf)
        {
            self.distrusted.borrow_mut().insert(*node, Instant::now());
        }
        result
    }

    async fn group_write(
        &self,
        mut writer: GroupWriter<'_, Watched<N>>,
        sources: &mut VecDeque<Source>,
        done: &mut Vec<(Source, Moves)>,
    ) -> Result<bool, Error> {
        let started = Stopwatch::start();
        let (taken, mut moved) = (Taken::default(), Vec::new());
        while let Some(source) = sources.front() {
            let Some(moves) = self.source_write(source, &taken, &mut writer, &mut moved).await? else {
                break;
            };
            done.extend(sources.pop_front().map(|source| (source, moves)));
        }
        if !moved.is_empty() {
            let group = writer.finish(&self.rate).await?;
            // One with a hole would be worse than the copies
            let check = |volume: &GroupVolume| {
                self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, 0..1)
            };
            try_join_all(group.volumes().map(check)).await?;
            self.check_is_new(started)?;
            // Before any chunk is said to be there, so that it can be restored from then on
            self.again.call(async || self.catalog.group_create(&group).await).await?;
            self.count(|numbers| numbers.groups_made += 1);
            tracing::debug!(group = %group.id, chunks = moved.len(), "made a group");
            self.survey.borrow_mut().add_new_group(group);
            let changes = stream::iter(mem::take(&mut moved)).map(|chunk| self.chunk_regroup(chunk, started));
            pin!(changes.buffer_unordered(CHANGES)).try_collect::<()>().await?;
        }
        let is_whole = done.iter().all(|(_, moves)| moves.is_whole);
        for (source, moves) in done {
            self.source_done(source, *moves).await;
        }
        Ok(is_whole)
    }

    /// Notes that all that can be moved out of a volume was moved, and looks whether nothing
    /// in it is used any more, so that its space is free soon.
    pub(crate) async fn source_done(&self, source: &Source, moves: Moves) {
        let volume = source.volume;
        if matches!(self.known.get(volume), Some(Known::Used { .. })) {
            self.known.forget(volume);
        }
        let is_damaged = !moves.is_whole && !moves.may_pass;
        if is_damaged && source.restored.is_none() && self.survey.borrow().is_grouped(volume) {
            // The others of the group may restore what can't be read in it
            self.known.set(volume, Known::damaged());
            return;
        }
        if !moves.may_pass {
            self.note_saved(volume);
        }
        let info = self.survey.borrow().volume(volume);
        if let Some(info) = info.filter(|info| info.closed_ms.is_some_and(|at| self.is_old(at))) {
            self.volume_is_over(&info).await;
        }
    }

    /// Writes the used chunks of a volume. Returns nothing if the group is full.
    async fn source_write(
        &self,
        source: &Source,
        taken: &Taken,
        writer: &mut GroupWriter<'_, Watched<N>>,
        moved: &mut Vec<Moved>,
    ) -> Result<Option<Moves>, Error> {
        let mut moves = Moves::default();
        let mut chunks = pin!(self.source_chunks(source, taken));
        loop {
            let chunk = match timeout(writer.patience(), chunks.next()).await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(Some(moves)),
                Err(_) => {
                    // The node would give up on it. The next chunk gets another volume
                    writer.volume_close().await?;
                    continue;
                }
            };
            let (used, data) = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    // The others can be saved all the same
                    self.note_unmoved(source.volume, &error, &mut moves);
                    continue;
                }
            };
            let Some(new) = writer.chunk_write(used.listed.owner, data).await? else { return Ok(None) };
            let (length, old) = (used.chunk.length, used.chunk.offsets);
            moved.push(Moved { owner: used.owner, length, old, new });
        }
    }

    pub(crate) fn note_unmoved(&self, volume: VolumeKey, error: &Error, moves: &mut Moves) {
        moves.is_whole = false;
        moves.may_pass |= !matches!(error, Error::Damaged { .. } | Error::NotRestored { .. });
        self.note_problem();
        tracing::warn!(%volume, %error, "can't move a chunk out of a volume");
    }

    /// Tells the catalog that a chunk is in a group now, which takes the place of all its
    /// copies.
    async fn chunk_regroup(&self, chunk: Moved, started: Stopwatch) -> Result<(), Error> {
        self.check_is_new(started)?;
        // If it isn't so, the chunk was deleted or changed
        if self
            .again
            .call(async || self.catalog.chunk_replace(&chunk.owner, &chunk.old, &[chunk.new]).await)
            .await?
        {
            self.count(|numbers| numbers.bytes_moved += chunk.length);
        }
        Ok(())
    }

    /// Returns a node for each volume of a group, all of them different, if there are enough
    /// with room. One whose disk has damaged a new volume isn't used for a while.
    fn pick_places(&self, scheme: Scheme, volume: u64) -> Option<Vec<NodeId>> {
        let mut distrusted = self.distrusted.borrow_mut();
        distrusted.retain(|_, at| at.elapsed() < DISTRUST);
        // A node that others can't reach takes no whole volumes
        let is_fit =
            |node: &&Node| !node.record.replica_address.is_empty() && !distrusted.contains_key(&node.id);
        let nodes: Vec<_> = self.good_nodes().iter().filter(is_fit).cloned().collect();
        let mut places = Vec::new();
        while places.len() < scheme.volumes() {
            places.push(node_pick(&nodes, &places, None, volume)?);
        }
        Some(places)
    }
}

/// How many chunks are read at the same time.
const READS: usize = 8;

/// A volume whose used chunks go into a new group.
#[derive(Clone, Debug)]
pub(crate) struct Source {
    pub(crate) volume: VolumeKey,
    /// About how much it gives.
    pub(crate) bytes: u64,
    /// The largest chunk of that.
    pub(crate) largest: u64,
    /// How its bytes are found if it is lost or damaged.
    pub(crate) restored: Option<Restored>,
}

/// A volume of a group that nobody can go through as usual.
#[derive(Clone, Debug)]
pub(crate) struct Restored {
    pub(crate) group: GroupRecord,
    /// The number of the volume in the group.
    pub(crate) number: usize,
    /// The way to try first.
    pub(crate) way: Way,
}

/// The copies of the chunks that a new group has already.
pub(crate) type Taken = RefCell<HashSet<Offset>>;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads the used chunks of a volume, each from any copy that is good, but for those
    /// that are `taken`, and takes them. It goes on after an error that is only about one
    /// chunk.
    pub(crate) fn source_chunks<'a>(
        &'a self,
        source: &'a Source,
        taken: &'a Taken,
    ) -> LocalBoxStream<'a, Result<(UsedChunk, Bytes), Error>> {
        let Some(Restored { group, number, way }) = &source.restored else {
            let chunks = self.used_chunks(source.volume);
            let new = chunks.filter_map(async |used| used.map(|used| take(taken, used)).transpose());
            let read = move |used: Result<UsedChunk, Error>| async move {
                let used = used?;
                let data = self.chunk_fetch(&used.chunk).await?;
                Ok((used, data))
            };
            return new.map(read).buffered(READS).boxed_local();
        };
        let look = move |restored: Result<_, Error>| async move {
            let (listed, data) = restored?;
            let Some(used) = self.look_up(source.volume, listed).await? else { return Ok(None) };
            let data = match check_data(&used.chunk, used.listed.offset, data) {
                Ok(data) => data,
                // Another copy may be the right one
                Err(_) => self.chunk_fetch(&used.chunk).await?,
            };
            Ok(Some((used, data)))
        };
        let used = self.chunks_restore(group, *number, *way).map(look).buffered(READS);
        let new = used.filter_map(async |used| {
            used.map(|used| used.and_then(|(used, data)| Some((take(taken, used)?, data)))).transpose()
        });
        new.boxed_local()
    }
}

/// Takes a chunk with all its copies, unless it is taken already.
fn take(taken: &Taken, used: UsedChunk) -> Option<UsedChunk> {
    let mut taken = taken.borrow_mut();
    let is_new = !taken.contains(&used.listed.offset);
    taken.extend(&used.chunk.offsets);
    is_new.then_some(used)
}

/// How long a volume waits for its next chunk. A node gives up after 60 seconds.
const IDLE: Duration = Duration::from_secs(20);
/// About how many bytes of memory it may take to remember the chunks of a group. Those with
/// very small chunks get smaller volumes.
const MAX_MEMORY: usize = 64 << 20;
/// About what a chunk takes of that besides its owner: where it was, where it is, and that it
/// was seen.
const CHUNK_MEMORY: usize = 400;

/// Writes the volumes of a new group, each to another node. Until the catalog knows the
/// group, nobody uses them, and they are deleted like all unused volumes.
#[derive(Debug)]
pub(crate) struct GroupWriter<'a, N: Nodes> {
    nodes: &'a N,
    scheme: Scheme,
    /// A node for each volume, in the order of their numbers.
    places: Vec<NodeId>,
    /// About how many bytes a volume with data gets.
    limit: u64,
    open: Option<OpenVolume<N::Writer>>,
    /// The volumes with data that are closed.
    data: Vec<GroupVolume>,
    /// What must be in them.
    written: Vec<Vec<Written>>,
}

/// A chunk that was written: where, and the CRC of its data.
type Written = (u64, u32);

#[derive(Debug)]
struct OpenVolume<W> {
    writer: W,
    bytes: u64,
    chunks: Vec<Written>,
    /// What it takes to remember the chunks.
    memory: usize,
    /// When the node has got something last.
    last: Instant,
}

impl<'a, N: Nodes> GroupWriter<'a, N> {
    pub(crate) fn new(nodes: &'a N, scheme: Scheme, places: Vec<NodeId>, limit: u64) -> Self {
        Self { nodes, scheme, places, limit, open: None, data: Vec::new(), written: Vec::new() }
    }

    /// Writes a chunk, and returns where it will be. Nothing if the group is full.
    pub(crate) async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Option<Offset>, Error> {
        let size = data.len() as u64 + owner.len() as u64 + OVERHEAD;
        let memory = CHUNK_MEMORY + owner.len();
        let has_room = |open: &OpenVolume<_>| {
            open.bytes + size <= self.limit && open.memory + memory <= MAX_MEMORY / self.scheme.data()
        };
        if self.open.as_ref().is_some_and(|open| !has_room(open)) {
            self.volume_close().await?;
        }
        if self.open.is_none() {
            if self.data.len() == self.scheme.data() {
                return Ok(None);
            }
            self.volume_open().await?;
        }
        let open = self.open.as_mut().expect("it was just opened");
        let crc = crc32c(&data);
        let offset = open.writer.chunk_write(owner, data).await?;
        open.bytes += size;
        open.chunks.push((offset.position, crc));
        open.memory += memory;
        open.last = Instant::now();
        Ok(Some(offset))
    }

    /// Writes what is missing of the group. It is there and on disk when this returns.
    pub(crate) async fn finish(mut self, rate: &Rate) -> Result<GroupRecord, Error> {
        self.volume_close().await?;
        // A small group may have volumes without chunks
        while self.data.len() < self.scheme.data() {
            self.volume_open().await?;
            self.volume_close().await?;
        }
        let length = self.data.iter().map(|volume| volume.length).max().unwrap_or_default();
        let places = &self.places[self.scheme.data()..];
        let create = |node: &NodeId| self.nodes.volume_create(*node, VolumeKind::Parity, length);
        let mut parity = try_join_all(places.iter().map(create)).await?;
        let encoder = Encoder::new(self.scheme);
        let mut checks: Vec<_> = self
            .data
            .iter()
            .zip(mem::take(&mut self.written))
            .map(|(volume, written)| Check::new(volume, written))
            .collect();
        let mut start = 0;
        while start < length {
            let end = length.min(start + PIECE);
            rate.take((end - start) * self.data.len() as u64).await;
            let read = |volume: &GroupVolume| self.nodes.volume_read(key(volume), start..end);
            let data = try_join_all(self.data.iter().map(read)).await?;
            for (check, piece) in checks.iter_mut().zip(&data) {
                check.add(start, piece)?;
            }
            let pieces = encoder.encode(&data.iter().map(|piece| &piece[..]).collect::<Vec<_>>())?;
            let write = parity.iter_mut().zip(pieces).map(|(volume, piece)| volume.bytes_write(piece.into()));
            try_join_all(write).await?;
            start = end;
        }
        // Parity of what is wrong would make it right for good
        checks.iter().try_for_each(Check::finish)?;
        let parity = try_join_all(parity.into_iter().map(close)).await?;
        Ok(GroupRecord { id: Uuid::new_v4(), created_ms: now_ms(), data: self.data, parity })
    }

    async fn volume_open(&mut self) -> Result<(), Error> {
        let node = self.places[self.data.len()];
        let writer = self.nodes.volume_create(node, VolumeKind::Data, self.limit).await?;
        self.open =
            Some(OpenVolume { writer, bytes: 0, chunks: Vec::new(), memory: 0, last: Instant::now() });
        Ok(())
    }

    /// Returns how long the open volume may still wait for its next chunk.
    pub(crate) fn patience(&self) -> Duration {
        self.open.as_ref().map_or(IDLE, |open| IDLE.saturating_sub(open.last.elapsed()))
    }

    /// Ends the volume that is open, if there is one.
    pub(crate) async fn volume_close(&mut self) -> Result<(), Error> {
        if let Some(open) = self.open.take() {
            self.data.push(close(open.writer).await?);
            self.written.push(open.chunks);
        }
        Ok(())
    }
}

/// Checks that a volume has what was written to it, when it is read again.
struct Check {
    volume: VolumeKey,
    length: u64,
    parser: VolumeParser,
    written: std::vec::IntoIter<Written>,
}

impl Check {
    fn new(volume: &GroupVolume, written: Vec<Written>) -> Self {
        let parser = VolumeParser::new(volume.shelf, volume.volume, volume.length);
        Self { volume: key(volume), length: volume.length, parser, written: written.into_iter() }
    }

    /// Adds the bytes from `start` on. Behind the end of the volume there are zeros.
    fn add(&mut self, start: u64, bytes: &[u8]) -> Result<(), Error> {
        let left = usize::try_from(self.length.saturating_sub(start)).unwrap_or(usize::MAX);
        self.parser.push(&bytes[..left.min(bytes.len())]);
        while let Some(chunk) = self.parser.next_chunk().map_err(|error| self.damaged(error.to_string()))? {
            if self.written.next() != Some((chunk.offset.position, chunk.crc)) {
                return Err(self.damaged(format!("the chunk at {} is another one", chunk.offset)));
            }
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        let is_all = self.parser.is_done() && self.written.as_slice().is_empty();
        if is_all { Ok(()) } else { Err(self.damaged("something is missing".to_owned())) }
    }

    fn damaged(&self, reason: String) -> Error {
        Error::Damaged { volume: self.volume, reason }
    }
}

async fn close(writer: impl VolumeWriter) -> Result<GroupVolume, Error> {
    let VolumeKey { shelf, volume } = writer.volume();
    Ok(GroupVolume { shelf, volume, length: writer.close().await? })
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}
