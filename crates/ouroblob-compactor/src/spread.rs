//! How data gets to other zones that is placed badly: it was written while a zone was away,
//! or before the nodes had zones.

use std::collections::BTreeMap;
use std::iter;
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::view::Others;
use crate::view::Presence;
use crate::view::node_pick;

/// How many chunks are remembered at most. The next look at all finds the others.
pub(crate) const MAX_MISPLACED: usize = 50_000;
/// How many are moved at the same time.
const MOVES: usize = 8;

/// Which groups the zones allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Layout {
    /// Any, spread as evenly as possible. Copies wouldn't outlive the loss of a zone either.
    Any,
    /// Those that outlive the loss of a zone, for which there are enough zones and nodes.
    Safe,
    /// None, as no group would outlive what copies do.
    Copies,
}

/// A chunk with too many copies in one zone.
#[derive(Clone, Debug)]
pub(crate) struct Misplaced {
    pub(crate) owner: ChunkOwner,
    pub(crate) chunk: Chunk,
    /// The time of its record.
    pub(crate) written_ms: u64,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Returns which new groups there can be, so that old data is as safe in them as it was.
    /// Zones and nodes that are away count, too, unless they have been for so long that nobody
    /// can expect them back.
    pub(crate) fn layout(&self, scheme: Scheme) -> Layout {
        let view = self.view();
        let mut zones = BTreeMap::<&str, usize>::new();
        for node in view.nodes.iter().filter(|node| !node.record.replica_address.is_empty()) {
            let mut shelves = view.shelves.iter().filter(|(_, owner)| **owner == node.id);
            if shelves.any(|(shelf, _)| !view.leaving.contains_key(shelf)) {
                *zones.entry(&node.record.zone).or_default() += 1;
            }
        }
        for (shelf, zone) in view.zones.iter() {
            if self.shelves.presence(shelf) != Presence::Here
                && !self.shelves.is_away_for(shelf, self.options.min_age)
                && !view.leaving.contains_key(&shelf)
            {
                *zones.entry(zone).or_default() += 1;
            }
        }
        let most = scheme.volumes() - scheme.data();
        let places: usize = zones.values().map(|nodes| *nodes.min(&most)).sum();
        // With too few nodes, there are no groups anyway
        let has_nodes = zones.values().sum::<usize>() >= scheme.volumes();
        match zones.len() {
            _ if places >= scheme.volumes() => Layout::Safe,
            2.. if has_nodes && self.options.zone_safe_groups => Layout::Copies,
            _ => Layout::Any,
        }
    }

    /// Moves copies out of the zones that have too many of the same chunk. It stops after a
    /// while, as other work waits, and goes on in the next round.
    pub(crate) async fn copies_spread(&self) {
        let start = Instant::now();
        let next = || {
            let has_time = start.elapsed() < self.options.interval;
            has_time.then(|| self.misplaced.borrow_mut().pop()).flatten()
        };
        let moves = iter::from_fn(next).map(|Misplaced { owner, mut chunk, written_ms }| async move {
            loop {
                self.step().await;
                let _slot = self.chunk_slots.take().await;
                let view = self.view();
                if chunk.offsets.iter().any(|offset| {
                    view.zones.get(offset.shelf).is_none()
                        || !self.is_good(offset, written_ms)
                        || self.survey.borrow().is_grouped((*offset).into())
                }) {
                    return Ok(());
                }
                // From the zone with the most to one with at least two less
                let all = self.places_of(&chunk.offsets);
                let crowd =
                    |offset: &Offset| view.zones.get(offset.shelf).map_or(0, |zone| all.count_in(zone));
                let Some(from) = chunk.offsets.iter().copied().max_by_key(crowd) else { return Ok(()) };
                let Some(most) = crowd(&from).checked_sub(2) else { return Ok(()) };
                let places = Others { most: Some(most), ..all };
                if node_pick(&self.good_nodes(), &places, chunk.length, &self.nodes.rates).is_none() {
                    return Ok(());
                }

                let data = self.chunk_fetch(&chunk).await?;
                let started = Stopwatch::start();
                let name = Bytes::copy_from_slice(owner.as_str().as_bytes());
                let written = self.copies_write((name, data), 1, places, chunk.offsets.clone()).await;
                let to = *written.first().ok_or(Error::NoRoom)?;
                self.check_is_new(started)?;
                let new = |offset: &Offset| if *offset == from { to } else { *offset };
                let moved: Vec<_> = chunk.offsets.iter().map(new).collect();
                // If it isn't so, the chunk was deleted or changed
                let replace = async || {
                    self.catalog
                        .chunk_replace(&owner, &chunk.offsets, &moved, started, self.options.max_write_time)
                        .await
                };
                if !self.again.call(replace).await? {
                    return Ok(());
                }
                self.count(|numbers| numbers.bytes_moved += chunk.length);
                chunk.offsets = moved;
            }
        });
        let log = async |moved: Result<(), Error>| {
            if let Err(error) = moved {
                self.note_problem();
                tracing::warn!(%error, "can't move a copy to another zone");
            }
        };
        stream::iter(moves).buffer_unordered(MOVES).for_each(log).await;
    }
}
