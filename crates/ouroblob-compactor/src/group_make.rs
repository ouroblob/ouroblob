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
use futures_util::future::join_all;
use futures_util::future::try_join_all;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Error as CatalogError;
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
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeWriter;
use crate::free::OVERHEAD;
use crate::free::UsedChunk;
use crate::repair::check_data;
use crate::restore::PIECE;
use crate::restore::Way;
use crate::spread::Layout;
use crate::survey::Known;
use crate::survey::Usage;
use crate::view::Others;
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
    /// there is enough for a full one. If the zones allow no new groups, it takes only what is in
    /// a group that is no better.
    pub(crate) async fn groups_make(
        &self,
        scheme: Scheme,
        mut sources: VecDeque<Source>,
    ) -> Result<(), Error> {
        let layout = self.layout(scheme);
        let keeps_copies = layout == Layout::Copies;
        if keeps_copies {
            let view = self.view();
            sources.retain(|source| {
                let group = self.survey.borrow().group_of(source.volume);
                group.is_some_and(|group| {
                    !view.zones.is_safe(group.volumes().map(|volume| volume.shelf), group.data.len())
                })
            });
        }
        if keeps_copies && !self.keeps_copies.get() {
            tracing::warn!(
                "old data stays as copies, which take more space than groups: there are too few zones, or nodes in them, for groups that outlive the loss of a zone, as copies do"
            );
        }
        self.keeps_copies.set(keeps_copies);

        // The old volumes in no group that have something that is used
        let old = if keeps_copies { Vec::new() } else { self.old_volumes() };
        for volume in old.into_iter().filter(|volume| volume.kind == VolumeKind::Data) {
            let usage = match self.known.get(volume.key) {
                // Without any chunk, it waits for those who may still read what has moved
                Some(Known::Used { usage, .. }) if usage.chunks > 0 => usage,
                // Some of it may be readable
                Some(Known::Damaged { is_unused: false, .. }) if !self.is_saved(volume.key) => {
                    Usage::default()
                }
                _ => continue,
            };
            let Usage { unique: bytes, largest, .. } = usage;
            // Two copies or more take more than a group does
            let (restored, must_move, frees_space) = (None, false, usage.bytes >= bytes * 2);
            let volume = volume.key;
            sources.push_back(Source { volume, bytes, largest, restored, must_move, frees_space });
        }

        // What frees space goes first, as it may go where the others can't
        sources.make_contiguous().sort_by_key(|source| !source.frees_space);
        let must_outlive = layout == Layout::Safe;
        // Several at the same time, each from sources of its own
        let full = self.options.group_volume * scheme.data() as u64;
        let (left, taken) = (RefCell::new(sources), RefCell::default());
        let make = async || {
            let mut attempt = 1;
            loop {
                // Also after one that has failed, as its node may be lost
                self.step().await;
                let _slot = self.group_slots.take().await;
                let mut sources = VecDeque::new();
                {
                    let mut left = left.borrow_mut();
                    if left.iter().map(|source| source.bytes).sum::<u64>() < full {
                        return Ok(());
                    }
                    let mut bytes = 0;
                    while bytes < full {
                        let source = left.pop_front().expect("they have as much");
                        bytes += source.bytes;
                        sources.push_back(source);
                    }
                }
                let frees_space = sources.iter().all(|source| source.frees_space);
                let limit = self.options.group_volume;
                let Some(writer) = self.group_begin(scheme, limit, must_outlive, frees_space) else {
                    if must_outlive && self.group_begin(scheme, limit, false, frees_space).is_some() {
                        self.note_problem();
                        tracing::warn!("a zone is away or has no room, so new groups wait for it");
                    }
                    return Ok(());
                };
                match self.group_make(writer, &mut sources, &taken).await {
                    Err(error) if attempt < ATTEMPTS && error.is_of_node() => attempt += 1,
                    result => {
                        result?;
                        attempt = 1;
                    }
                }
                let mut left = left.borrow_mut();
                sources.into_iter().rev().for_each(|source| left.push_front(source));
            }
        };
        let all = join_all((0..self.group_slots.count).map(|_| make())).await;
        all.into_iter().collect::<Result<(), Error>>()?;

        // What must move anyway goes into a smaller one if it can't fill one
        let mut sources = left.into_inner();
        sources.retain(|source| source.must_move);
        while !sources.is_empty() {
            self.step().await;
            let _slot = self.group_slots.take().await;
            let limit = self.limit_for(scheme, &sources);
            let Some(writer) = self.group_begin(scheme, limit, must_outlive, false) else { break };
            self.group_make(writer, &mut sources, &taken).await?;
        }
        Ok(())
    }

    /// Returns how large the volumes of a new group must be for all that these sources have,
    /// although none can be filled to the last byte. If it is little, they are smaller rather
    /// than empty.
    pub(crate) fn limit_for(&self, scheme: Scheme, sources: &VecDeque<Source>) -> u64 {
        let bytes: u64 = sources.iter().map(|source| source.bytes).sum();
        let largest = sources.iter().map(|source| source.largest).max().unwrap_or_default();
        let share = bytes.div_ceil(scheme.data() as u64);
        let most = self.options.group_volume;
        (share + share / 20 + largest).clamp(most / 256, 2 * most)
    }

    /// Finds another node for each volume of a new group, which get about so many bytes, if
    /// there are enough with room, and if no zone gets more of them than can be lost, or that
    /// doesn't matter. One whose disk has damaged a new volume isn't used for a while. If it
    /// `frees_space` in the end, nodes that are full for users will do, too.
    pub(crate) fn group_begin(
        &self,
        scheme: Scheme,
        limit: u64,
        must_outlive: bool,
        frees_space: bool,
    ) -> Option<GroupWriter<'_, N>> {
        let mut distrusted = self.distrusted.borrow_mut();
        distrusted.retain(|_, at| at.elapsed() < DISTRUST);
        // A node that others can't reach takes no whole volumes
        let is_fit =
            |node: &&Node| !node.record.replica_address.is_empty() && !distrusted.contains_key(&node.id);
        let nodes: Vec<_> = self.good_nodes().iter().filter(is_fit).cloned().collect();
        let most = must_outlive.then_some(scheme.volumes() - scheme.data() - 1);
        let mut places = Others { most, frees_space, ..Others::default() };
        while places.nodes.len() < scheme.volumes() {
            places.add(&nodes, node_pick(&nodes, &places, limit, &self.nodes.rates)?);
        }
        Some(self.group_begin_at(scheme, limit, places.nodes, frees_space))
    }

    /// Begins a group with a volume on each of these nodes, which must be as many as it has.
    pub(crate) fn group_begin_at(
        &self,
        scheme: Scheme,
        limit: u64,
        places: Vec<NodeId>,
        frees_space: bool,
    ) -> GroupWriter<'_, N> {
        let (data, written) = (Vec::new(), Vec::new());
        GroupWriter { nodes: &self.nodes, scheme, places, limit, frees_space, open: None, data, written }
    }

    /// Makes one group of what the first sources have, and removes those that are done.
    /// Returns whether all that they have was moved. After an error, all sources are still
    /// there, and nodes that have failed are not taken again for a while.
    pub(crate) async fn group_make(
        &self,
        mut writer: GroupWriter<'_, N>,
        sources: &mut VecDeque<Source>,
        taken_by_all: &RefCell<HashSet<Offset>>,
    ) -> Result<bool, Error> {
        let taken = Taken { by_all: taken_by_all, here: RefCell::default() };
        let mut done = Vec::<(Source, Moves)>::new();
        let make = async {
            let started = Stopwatch::start();
            let mut moved = Vec::new();

            // Writes the used chunks of one volume after the other, until the group is full
            'sources: while let Some(source) = sources.front() {
                let mut moves = Moves::default();
                {
                    let mut chunks = pin!(self.source_chunks(source, &taken));
                    loop {
                        // How long the open volume may still wait for it
                        let idle = |open: &OpenVolume<_>| IDLE.saturating_sub(open.last.elapsed());
                        let wait = writer.open.as_ref().map_or(IDLE, idle);
                        let chunk = match timeout(wait, chunks.next()).await {
                            Ok(Some(chunk)) => chunk,
                            Ok(None) => break,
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
                        let written = writer.chunk_write(used.listed.owner, data).await?;
                        let Some(new) = written else { break 'sources };
                        let (length, old) = (used.chunk.length, used.chunk.offsets);
                        moved.push(Moved { owner: used.owner, length, old, new });
                    }
                }
                done.extend(sources.pop_front().map(|source| (source, moves)));
            }

            if !moved.is_empty() {
                let group = writer.finish().await?;
                // One with a hole would be worse than the copies
                let check = |volume: &GroupVolume| {
                    self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, 0..1)
                };
                try_join_all(group.volumes().map(check)).await?;
                let limit = self.options.max_write_time;
                // Before any chunk is said to be there, so that it can be restored from then on
                let create = async || match started.elapsed() < limit {
                    true => self.catalog.group_create(&group).await,
                    false => Err(CatalogError::TooSlow),
                };
                self.again.call(create).await?;
                self.count(|numbers| numbers.groups_made += 1);
                tracing::debug!(group = %group.id, chunks = moved.len(), "made a group");
                {
                    // Its volumes are not in the list yet
                    let mut survey = self.survey.borrow_mut();
                    for (number, volume) in group.volumes().enumerate() {
                        let is_data = number < group.data.len();
                        let info = VolumeInfo {
                            key: key(volume),
                            kind: if is_data { VolumeKind::Data } else { VolumeKind::Parity },
                            length: volume.length,
                            closed_ms: Some(group.created_ms),
                            is_abandoned: false,
                        };
                        if let Some(volumes) = survey.volumes.get_mut(&volume.shelf) {
                            volumes.insert(info.key, info);
                        }
                    }
                    survey.add_group(group);
                }

                // Tells the catalog that each chunk is in a group now, which takes the place of
                // all its copies
                let changes = stream::iter(mem::take(&mut moved)).map(|chunk| async move {
                    self.check_is_new(started)?;
                    let Moved { owner, length, old, new } = chunk;
                    // If it isn't so, the chunk was deleted or changed
                    let replace = async || {
                        self.catalog
                            .chunk_replace(&owner, &old, &[new], started, self.options.max_write_time)
                            .await
                    };
                    if self.again.call(replace).await? {
                        self.count(|numbers| numbers.bytes_moved += length);
                    }
                    Ok::<_, Error>(())
                });
                pin!(changes.buffer_unordered(CHANGES)).try_collect::<()>().await?;
            }
            for (source, moves) in &done {
                self.source_done(source, *moves).await;
            }
            Ok(done.iter().all(|(_, moves)| moves.is_whole))
        };
        let result = make.await;
        for offset in taken.here.take() {
            taken_by_all.borrow_mut().remove(&offset);
        }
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
            let mut saved = self.saved.borrow_mut();
            saved.retain(|_, at| at.elapsed() < self.options.look_again);
            saved.insert(volume, Instant::now());
        }
        let info = self.survey.borrow().volume(volume);
        if let Some(info) = info.filter(|info| info.closed_ms.is_some_and(|at| self.is_old(at))) {
            self.volume_is_over(&info).await;
        }
    }

    pub(crate) fn note_unmoved(&self, volume: VolumeKey, error: &Error, moves: &mut Moves) {
        moves.is_whole = false;
        moves.may_pass |= !matches!(error, Error::Damaged { .. } | Error::NotRestored { .. });
        self.note_problem();
        tracing::warn!(%volume, %error, "can't move a chunk out of a volume");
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
    /// Whether it can't stay until there is enough for a full group.
    pub(crate) must_move: bool,
    /// Whether it takes much more space than what is used of it does in a group.
    pub(crate) frees_space: bool,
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
#[derive(Debug)]
pub(crate) struct Taken<'a> {
    /// Also those of the groups that are made at the same time.
    pub(crate) by_all: &'a RefCell<HashSet<Offset>>,
    pub(crate) here: RefCell<Vec<Offset>>,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Reads the used chunks of a volume, each from any copy that is good, but for those
    /// that are `taken`, and takes them. It goes on after an error that is only about one
    /// chunk.
    pub(crate) fn source_chunks<'a>(
        &'a self,
        source: &'a Source,
        taken: &'a Taken<'a>,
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
            let Some(used) = self.look_up(source.volume, listed).await?.used else { return Ok(None) };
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
fn take(taken: &Taken<'_>, used: UsedChunk) -> Option<UsedChunk> {
    let mut by_all = taken.by_all.borrow_mut();
    if by_all.contains(&used.listed.offset) {
        return None;
    }
    by_all.extend(&used.chunk.offsets);
    taken.here.borrow_mut().extend(&used.chunk.offsets);
    Some(used)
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
pub(crate) struct GroupWriter<'a, N: Nodes> {
    nodes: &'a Watched<N>,
    scheme: Scheme,
    /// A node for each volume, in the order of their numbers.
    places: Vec<NodeId>,
    /// About how many bytes a volume with data gets.
    limit: u64,
    /// Whether it takes the place of more than it needs.
    frees_space: bool,
    open: Option<OpenVolume<<Watched<N> as Nodes>::Writer>>,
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

impl<N: Nodes> GroupWriter<'_, N> {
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
    pub(crate) async fn finish(mut self) -> Result<GroupRecord, Error> {
        self.volume_close().await?;
        // A small group may have volumes without chunks
        while self.data.len() < self.scheme.data() {
            self.volume_open().await?;
            self.volume_close().await?;
        }
        let length = self.data.iter().map(|volume| volume.length).max().unwrap_or_default();
        let places = &self.places[self.scheme.data()..];
        let create =
            |node: &NodeId| self.nodes.volume_create(*node, VolumeKind::Parity, length, self.frees_space);
        let mut parity = try_join_all(places.iter().map(create)).await?;
        let encoder = Encoder::new(self.scheme);
        // Reads the volumes for that, and checks that they have what was written to them, as
        // parity of what is wrong would make it right for good
        let damaged = |volume: &GroupVolume, reason| Error::Damaged { volume: key(volume), reason };
        let parser = |volume: &GroupVolume| VolumeParser::new(volume.shelf, volume.volume, volume.length);
        let mut parsers: Vec<_> = self.data.iter().map(parser).collect();
        let mut written: Vec<_> = mem::take(&mut self.written).into_iter().map(Vec::into_iter).collect();
        let mut start = 0;
        while start < length {
            let end = length.min(start + PIECE);
            join_all(self.data.iter().map(|volume| self.nodes.take(volume.shelf, end - start))).await;
            let read = |volume: &GroupVolume| self.nodes.volume_read(key(volume), start..end);
            let data = try_join_all(self.data.iter().map(read)).await?;
            for (number, volume) in self.data.iter().enumerate() {
                // Behind the end of the volume there are zeros
                let left = usize::try_from(volume.length.saturating_sub(start)).unwrap_or(usize::MAX);
                parsers[number].push(&data[number][..left.min(data[number].len())]);
                let next = |parser: &mut VolumeParser| {
                    parser.next_chunk().map_err(|error| Error::of_bytes(key(volume), &error))
                };
                while let Some(chunk) = next(&mut parsers[number])? {
                    if written[number].next() != Some((chunk.offset.position, chunk.crc)) {
                        return Err(damaged(volume, format!("the chunk at {} is another one", chunk.offset)));
                    }
                }
            }
            let pieces = encoder.encode(&data.iter().map(|piece| &piece[..]).collect::<Vec<_>>())?;
            let write = parity.iter_mut().zip(pieces).map(|(volume, piece)| volume.bytes_write(piece.into()));
            try_join_all(write).await?;
            start = end;
        }
        for (number, volume) in self.data.iter().enumerate() {
            if !parsers[number].is_done() || !written[number].as_slice().is_empty() {
                return Err(damaged(volume, "something is missing".to_owned()));
            }
        }
        let parity = try_join_all(parity.into_iter().map(close)).await?;
        Ok(GroupRecord { id: Uuid::new_v4(), created_ms: now_ms(), data: self.data, parity })
    }

    async fn volume_open(&mut self) -> Result<(), Error> {
        let node = self.places[self.data.len()];
        let writer = self.nodes.volume_create(node, VolumeKind::Data, self.limit, self.frees_space).await?;
        self.open =
            Some(OpenVolume { writer, bytes: 0, chunks: Vec::new(), memory: 0, last: Instant::now() });
        Ok(())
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

async fn close(writer: impl VolumeWriter) -> Result<GroupVolume, Error> {
    let VolumeKey { shelf, volume } = writer.volume();
    Ok(GroupVolume { shelf, volume, length: writer.close().await? })
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}
