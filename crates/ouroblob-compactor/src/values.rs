//! What belongs to the values of users: their data is looked after like that of objects, but by the
//! records of its pieces, as only users change those of their keys.

use std::collections::BTreeSet;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::walk::PAGE;
use crate::walk::Walk;

/// How many pieces are looked at at the same time.
const PIECES: usize = 64;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Repairs the chunks of all values, and notes them. Returns whether it got to the end before
    /// more shelves were lost.
    pub(crate) async fn values_walk(&self, all: Walk<'_>) -> Result<bool, Error> {
        let namespaces = self.again.call(async || self.catalog.value_namespaces().await).await?;
        let replicas = self.cluster.config_get(BUCKET_REPLICAS).await.map_err(Error::Cluster)?;
        for namespace in &namespaces {
            let name = namespace.to_string();
            let mut walk = all;
            (walk.bucket, walk.replicas) = (&name, replicas.get() as usize);
            let mut start = None;
            loop {
                if !self.may_go_on(walk).await {
                    return Ok(false);
                }
                let list = async || self.catalog.value_walk(*namespace, start.as_deref(), PAGE).await;
                let page = self.again.call(list).await?;
                page.damaged.iter().for_each(|error| self.note_unread(walk, error));
                let repairs = page
                    .found
                    .iter()
                    .map(|piece| self.chunks_repair(walk, &piece.owner, &piece.chunks, piece.written_ms));
                stream::iter(repairs).buffer_unordered(PIECES).collect::<()>().await;
                start = page.next;
                if start.is_none() {
                    break;
                }
            }
        }
        // Only after the last key was read: some may be lost, and their data looks unused
        let namespaces: BTreeSet<_> = namespaces.into_iter().collect();
        if !namespaces.is_empty()
            && !self.again.call(async || self.catalog.values_are_whole(&namespaces).await).await?
        {
            all.is_complete.set(false);
            self.note_problem();
            tracing::error!(error = %Error::KeysLost, "can't tell all that is used");
        }
        Ok(true)
    }

    /// Deletes the records of pieces that no key has any more, once a day. That needs two looks, like
    /// their data.
    pub(crate) async fn pieces_clean(&self) {
        let pause = self.options.compare_interval.max(self.options.delete_delay);
        if self.pieces_looked.get().is_some_and(|at| at.elapsed() < pause) {
            return;
        }
        let began = Instant::now();
        let look = async {
            let (old_ms, mut start) = (self.old_ms.get(), None);
            loop {
                self.step().await;
                let list = async || self.catalog.piece_walk(start.as_deref(), PAGE).await;
                let page = self.again.call(list).await?;
                for error in &page.damaged {
                    self.note_problem();
                    tracing::error!(%error, "can't read the record of a piece, so its data stays");
                }
                let looks = page.found.iter().map(async |(piece, _)| {
                    let look = async || self.catalog.piece_unneeded(*piece, old_ms).await;
                    (*piece, self.again.call(look).await)
                });
                let looks: Vec<_> = stream::iter(looks).buffer_unordered(PIECES).collect().await;
                let (mut unneeded, mut namespaces) = (Vec::new(), BTreeSet::new());
                for (piece, found) in looks {
                    match found {
                        Ok(Some(found)) => {
                            namespaces.extend(found.record.holders.iter().map(|holder| holder.namespace));
                            unneeded.push((piece, found));
                        }
                        Ok(None) => _ = self.pieces_unneeded.borrow_mut().remove(&piece),
                        Err(error) => {
                            self.pieces_unneeded.borrow_mut().remove(&piece);
                            self.note_problem();
                            tracing::warn!(%piece, %error, "can't tell whether a key has a piece");
                        }
                    }
                }
                // Only after the last key was read, for all of them at once
                if !unneeded.is_empty()
                    && !self.again.call(async || self.catalog.values_are_whole(&namespaces).await).await?
                {
                    return Err(Error::KeysLost);
                }
                for (piece, found) in unneeded {
                    let since = *self.pieces_unneeded.borrow_mut().entry(piece).or_insert(began);
                    // The first look must be over for so long when this one began
                    if began.duration_since(since) < self.options.delete_delay || since == began {
                        continue;
                    }
                    if self.again.call(async || self.catalog.piece_delete(piece, &found).await).await? {
                        tracing::debug!(%piece, "deleted the record of a piece that no key has");
                    }
                    self.pieces_unneeded.borrow_mut().remove(&piece);
                }
                start = page.next;
                if start.is_none() {
                    return Ok::<_, Error>(());
                }
            }
        };
        if let Err(error) = look.await {
            // What was seen may be wrong, so it begins anew
            self.pieces_unneeded.take();
            self.note_problem();
            tracing::warn!(%error, "can't look for records of pieces that nobody needs");
        }
        self.pieces_looked.set(Some(Instant::now()));
    }
}
