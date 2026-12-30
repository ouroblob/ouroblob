//! How the chunks of a group become ordinary copies again, if there can't be another group.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::pin;

use bytes::Bytes;
use futures_util::StreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_types::Stopwatch;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::group_make::Moves;
use crate::group_source::Source;
use crate::group_source::Taken;
use crate::placement::node_pick;
use crate::volume_chunks::UsedChunk;

/// How many chunks are written at the same time.
const WRITES: usize = 8;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes what is used of groups as copies, one volume after the other. A group whose
    /// chunks can't all leave it is tried again later and later.
    pub(crate) async fn groups_scatter(&self, sources: VecDeque<Source>) -> Result<(), Error> {
        for source in sources {
            self.step().await;
            let Some(group) = self.survey.borrow().group_of(source.volume) else { continue };
            let lost = self.group_lost(&group);
            if self.troubles.may_try(group.id, lost) && !self.sources_scatter(&mut [source].into()).await? {
                self.troubles.note(group.id, lost, self.options.repair_interval);
            }
        }
        Ok(())
    }

    /// Writes the used chunks of these volumes as copies. Returns whether these were all.
    pub(crate) async fn sources_scatter(&self, sources: &mut VecDeque<Source>) -> Result<bool, Error> {
        let buckets = self.again.call(async || self.catalog.bucket_list().await).await?.into_iter();
        let replicas: HashMap<_, _> =
            buckets.map(|(_, bucket)| (bucket.id, bucket.replicas as usize)).collect();
        let mut are_whole = true;
        while let Some(source) = sources.pop_front() {
            let (taken, replicas) = (Taken::default(), &replicas);
            let copies = self.source_chunks(&source, &taken).map(|chunk| async move {
                let (used, data) = chunk?;
                // A part doesn't tell its bucket. If it needs more, they are made later
                let wanted = used.owner.bucket().and_then(|bucket| replicas.get(&bucket)).copied();
                self.chunk_scatter(used, data, wanted.unwrap_or(1)).await
            });
            let mut copies = pin!(copies.buffer_unordered(WRITES));
            let mut moves = Moves::default();
            while let Some(result) = copies.next().await {
                if let Err(error) = result {
                    self.note_unmoved(source.volume, &error, &mut moves);
                }
            }
            self.source_done(source.volume, moves).await;
            are_whole &= moves.is_whole;
        }
        Ok(are_whole)
    }

    /// Writes copies of a chunk that is in a group: as many as wanted, or as it takes to
    /// survive what a whole group does. It stays in its group if that can lose more now than
    /// the copies.
    async fn chunk_scatter(&self, used: UsedChunk, data: Bytes, wanted: usize) -> Result<(), Error> {
        self.pause().await;
        let UsedChunk { listed, owner, chunk } = used;
        let group = self.survey.borrow().group_of(listed.offset.into()).ok_or(Error::NoCopy)?;
        let wanted = wanted.max(group.parity.len() + 1);
        let (good, mut nodes) = (self.good_nodes(), Vec::new());
        while nodes.len() < wanted
            && let Some(node) = node_pick(&good, &nodes, None, chunk.length)
        {
            nodes.push(node);
        }
        let is_enough = |copies: usize| copies > self.group_spare(&group);
        if !is_enough(nodes.len()) {
            return Err(Error::NoRoom);
        }
        let started = Stopwatch::start();
        let offsets = self.copies_write((listed.owner, data), wanted, (Vec::new(), None), Vec::new()).await;
        self.check_is_new(started)?;
        // A node may have failed, or a volume that was away may be back
        if !is_enough(offsets.len()) {
            return Err(Error::NoRoom);
        }
        // If it isn't so, the chunk was deleted or changed
        if self
            .again
            .call(async || self.catalog.chunk_replace(&owner, &chunk.offsets, &offsets).await)
            .await?
        {
            self.count(|numbers| numbers.copies_made += offsets.len() as u64);
        }
        Ok(())
    }
}
