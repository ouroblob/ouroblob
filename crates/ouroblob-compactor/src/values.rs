//! What belongs to the values of users: their data is looked after like that of objects, but by the
//! records of its pieces, as only users change those of their keys.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::VALUE_REPLICAS;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::free::PAUSE_EVERY;
use crate::walk::PAGE;
use crate::walk::Walk;

/// How many pieces are looked at at the same time.
const PIECES: usize = 64;
/// How many pieces are remembered at most that no key has. The next days find the others.
const MAX_UNNEEDED: usize = if cfg!(compio_sim) { 20 } else { 1_000_000 };

/// How many namespaces are asked at the same time whether they have lost keys.
const CHECKS: usize = 8;
/// For how many times as long as it took all of them aren't asked again. Each has thousands of marks.
const REST: u32 = 10;
/// But for no longer than this, as whoever goes over the keys meanwhile doesn't notice a short loss.
const MAX_REST: Duration = Duration::from_secs(60);

/// What was found when all namespaces were asked whether they have lost keys.
#[derive(Clone, Debug)]
pub(crate) struct KeysChecked {
    began: Instant,
    /// How long it took those that have answered.
    took: Duration,
    /// Those that have, or that nobody could ask.
    failed: Vec<Uuid>,
}

impl<C: Catalog, M, N> Compactor<C, M, N> {
    /// Asks all namespaces whether they have lost keys, unless that was done a moment ago. Those
    /// that had then count as if they still had.
    pub(crate) async fn keys_watch(&self) {
        // Many volumes are looked at at the same time, and one answer is enough for all
        let _slot = self.keys_slot.take().await;
        let last = self.keys_checked.borrow().clone();
        match last {
            Some(last) if last.began.elapsed() < (last.took * REST).clamp(PAUSE_EVERY, MAX_REST) => {
                let now = Instant::now();
                self.keys_failed.borrow_mut().extend(last.failed.into_iter().map(|failed| (failed, now)));
            }
            _ => _ = self.keys_check(Instant::now(), None).await,
        }
    }

    /// Fails if one of these namespaces has lost keys, or had since a look at them began, or if
    /// nobody knows it. So this has to be asked before the look, and after its last key. Without
    /// any, it asks for all of them, and none that can't be reached holds it up.
    pub(crate) async fn keys_check(
        &self,
        began: Instant,
        namespaces: Option<&BTreeSet<Uuid>>,
    ) -> Result<(), Error> {
        let (start, all) = (Instant::now(), self.namespaces.borrow().clone());
        let asked = namespaces.unwrap_or(&all);
        let took = Cell::new(Duration::ZERO);
        let checks = asked.iter().map(async |namespace| {
            let one = BTreeSet::from([*namespace]);
            let ask = async || self.catalog.values_are_whole(&one).await;
            let is_whole = if namespaces.is_none() { ask().await } else { self.again.call(ask).await };
            if is_whole.is_ok() {
                took.set(start.elapsed());
            }
            (!matches!(is_whole, Ok(true))).then(|| {
                self.keys_failed.borrow_mut().insert(*namespace, Instant::now());
                *namespace
            })
        });
        let failed = stream::iter(checks).buffer_unordered(CHECKS).filter_map(async |failed| failed);
        let failed = failed.collect::<Vec<_>>().await;
        if namespaces.is_none() {
            self.keys_checked.replace(Some(KeysChecked { began: start, took: took.get(), failed }));
        }
        let all_failed = self.keys_failed.borrow();
        let has_failed = |namespace| all_failed.get(namespace).is_some_and(|at| *at >= began);
        if asked.iter().any(has_failed) { Err(Error::KeysLost) } else { Ok(()) }
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Repairs the chunks of all values, and notes them. Returns whether it got to the end before
    /// more shelves were lost. What can't be read doesn't stop it, or the objects would have to wait
    /// for a namespace that is gone, but nothing counts as unused then.
    pub(crate) async fn values_walk(&self, all: Walk<'_>) -> Result<bool, Error> {
        let give_up = |error: Error, namespace: Option<Uuid>| {
            all.is_complete.set(false);
            self.note_problem();
            tracing::error!(?namespace, %error, "can't go over all values of users");
        };
        let find = async {
            let namespaces = self.again.call(async || self.catalog.value_namespaces().await).await?;
            let replicas = self.cluster.config_get(VALUE_REPLICAS).await.map_err(Error::Cluster)?;
            Ok::<_, Error>((namespaces, replicas))
        };
        let (namespaces, replicas) = match find.await {
            Ok(found) => found,
            Err(error) => {
                give_up(error, None);
                return Ok(true);
            }
        };
        let (began, looked) = (Instant::now(), namespaces.iter().copied().collect::<BTreeSet<_>>());
        // If this fails, it only repairs
        _ = self.keys_check(began, Some(&looked)).await;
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
                let page = match self.again.call(list).await {
                    Ok(page) => page,
                    Err(error) => {
                        give_up(error.into(), Some(*namespace));
                        break;
                    }
                };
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
        if let Err(error) = self.keys_check(began, Some(&looked)).await {
            give_up(error, None);
        }
        // Also what no key has just now, as another one may get it. Those that nobody needs go away
        // by themselves
        let mut start = None;
        while all.is_looking_for_places() {
            if !self.may_go_on(all).await {
                return Ok(false);
            }
            let list = async || self.catalog.piece_walk(start.as_deref(), PAGE).await;
            match self.again.call(list).await {
                Ok(page) => {
                    page.damaged.iter().for_each(|error| self.note_unread(all, error));
                    let extents = page.found.iter().flat_map(|(_, record)| &record.extents);
                    extents.for_each(|extent| all.note(std::slice::from_ref(&extent.chunk)));
                    start = page.next;
                }
                Err(error) => give_up(error.into(), None),
            }
            if start.is_none() || !all.is_complete.get() {
                break;
            }
        }
        // Whoever goes over all namespaces misses the keys of one that nobody knows
        let mut unknown: BTreeSet<_> = {
            let mut seen = self.namespaces_seen.borrow_mut();
            seen.retain(|_, at| at.elapsed() < self.options.min_age);
            seen.keys().filter(|namespace| !looked.contains(namespace)).copied().collect()
        };
        // One that was given up has no keys to miss
        for namespace in unknown.clone() {
            let ask = async || self.catalog.namespace_given_up(namespace).await;
            if matches!(self.again.call(ask).await, Ok(true)) {
                unknown.remove(&namespace);
            }
        }
        if !unknown.is_empty() {
            all.is_complete.set(false);
            self.note_problem();
            tracing::error!(
                ?unknown,
                "some data is for namespaces that nobody here knows, so no disk counts as empty"
            );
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
            self.guards_check(began).await?;
            self.keys_check(began, None).await?;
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
                if !unneeded.is_empty() {
                    self.guards_check(began).await?;
                    self.keys_check(began, Some(&namespaces)).await?;
                }
                for (piece, found) in unneeded {
                    let since = {
                        let mut all = self.pieces_unneeded.borrow_mut();
                        if all.len() >= MAX_UNNEEDED && !all.contains_key(&piece) {
                            continue;
                        }
                        let (since, last) = all.entry(piece).or_insert((began, began));
                        *last = began;
                        *since
                    };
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
                    // Somebody else has deleted the others, and they would take the place of new ones
                    self.pieces_unneeded.borrow_mut().retain(|_, (_, last)| *last == began);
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
