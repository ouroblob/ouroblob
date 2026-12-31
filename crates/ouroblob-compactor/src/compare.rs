//! How copies are found once a day that are damaged, wrong or missing, without reading data.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::RunningCheck;
use ouroblob_catalog::ShelfCheck;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::CopyState;
use crate::Error;
use crate::ExpectedCopy;
use crate::Nodes;
use crate::VolumeKey;
use crate::nodes::MAX_CHECKS;
use crate::survey::Known;

/// How many records are read at once.
const PAGE: usize = 200;
/// How many copies are kept in memory until the nodes have compared them. The last page can
/// add some more.
const COPIES: usize = 50_000;
/// How many shelves are asked at the same time.
const SHELVES: usize = 32;
/// How often a node may fail to read the same bytes.
const ATTEMPTS: u32 = 3;
/// How long to wait before it is asked again.
const PAUSE: Duration = Duration::from_secs(1);
/// From how many missing copies on it is a matter of the whole shelf, if they are also more
/// than a tenth of all.
const MANY: u64 = 100;

/// What the metrics say about the daily check.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Compared {
    /// When the oldest of the last checks of all shelves began, in milliseconds since 1970.
    /// Nothing if a shelf had none yet.
    pub(crate) began_ms: Option<u64>,
    /// How many copies were bad and are still so.
    pub(crate) bad_copies: u64,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Tells the nodes which copies the catalog lists on their shelves, and replaces those that
    /// aren't there or are something else. Stops after a while, for the other work, and goes on
    /// in the next round, or in another process.
    pub(crate) async fn compare_all(&self) -> Result<(), Error> {
        let running = self.again.call(async || self.catalog.check_running().await).await?;
        let done = self.again.call(async || self.catalog.check_list().await).await?;
        // For the metrics: the oldest result, and what is still bad by the last ones or this one
        let note = |done: &BTreeMap<ShelfId, ShelfCheck>, running: &BTreeMap<ShelfId, ShelfCheck>| {
            let view = self.view();
            let began = view.shelves.keys().map(|shelf| done.get(shelf).map(|check| check.began_ms));
            let left = |checks: &BTreeMap<_, ShelfCheck>| checks.values().map(ShelfCheck::left).sum::<u64>();
            self.compared.set(Some(Compared {
                began_ms: began.min().flatten(),
                bad_copies: left(done).max(left(running)),
            }));
        };
        let mut check = match running {
            Some(running) => running,
            None => {
                note(&done, &BTreeMap::new());
                let last = done.values().map(|check| check.began_ms).max();
                let age = last.map(|last| Duration::from_millis(now_ms().saturating_sub(last)));
                if age.is_some_and(|age| age < self.options.compare_interval) {
                    return Ok(());
                }
                RunningCheck { began_ms: now_ms(), ..RunningCheck::default() }
            }
        };
        note(&done, &check.shelves);
        let started = Instant::now();
        let mut is_done = false;
        loop {
            self.step().await;

            // The next copies, by their shelves
            let (mut waiting, mut count) = (BTreeMap::<ShelfId, Vec<(ChunkOwner, ExpectedCopy)>>::new(), 0);
            while !is_done && count < COPIES {
                let list = async || self.catalog.chunk_walk(check.next.as_deref(), PAGE).await;
                // Whoever looks for lost copies tells about records that can't be read
                let page = self.again.call(list).await?;
                for (owner, chunks) in page.found {
                    // No node has what is in an archive
                    for chunk in chunks.into_iter().filter(|chunk| !self.is_archived(chunk)) {
                        for offset in chunk.offsets {
                            let copy = ExpectedCopy { offset, crc32c: chunk.crc32c };
                            waiting.entry(offset.shelf).or_default().push((owner.clone(), copy));
                            count += 1;
                        }
                    }
                }
                is_done = page.next.is_none();
                check.next = page.next;
            }
            for (shelf, copies) in &mut waiting {
                let found = check.shelves.entry(*shelf).or_default();
                let before = copies.len();
                copies.retain(|(_, copy)| {
                    let volume = VolumeKey::from(copy.offset);
                    // What it has is copied or restored already
                    let is_known = self.survey.borrow().is_abandoned(volume)
                        || matches!(self.known.get(volume), Some(Known::Damaged { .. }));
                    self.view().shelves.contains_key(shelf) && !is_known
                });
                found.skipped += (before - copies.len()) as u64;
                // The node goes through a volume from its start to its end
                copies.sort_unstable_by_key(|(_, copy)| (copy.offset.volume, copy.offset.position));
            }

            // One call to each shelf at a time, and what is urgent in between
            let mut suspects = Vec::new();
            loop {
                waiting.retain(|_, copies| !copies.is_empty());
                if waiting.is_empty() {
                    break;
                }
                let calls = waiting.iter().map(|(shelf, copies)| async {
                    let copies: Vec<_> = copies.iter().take(MAX_CHECKS).map(|(_, copy)| *copy).collect();
                    (*shelf, self.nodes.chunk_check(*shelf, &copies).await)
                });
                let answers: Vec<_> = stream::iter(calls).buffer_unordered(SHELVES).collect().await;
                for (shelf, answer) in answers {
                    let found = check.shelves.entry(shelf).or_default();
                    let copies = waiting.get_mut(&shelf).expect("it was asked for them");
                    let states = answer.unwrap_or_else(|error| {
                        self.note_problem();
                        tracing::warn!(%shelf, %error, "can't compare what a shelf has");
                        Vec::new()
                    });
                    let mut left = Vec::with_capacity(copies.len());
                    let states = states.into_iter().chain(std::iter::repeat(CopyState::NotChecked));
                    let before = copies.len();
                    for (copy, state) in copies.drain(..).zip(states) {
                        match state {
                            CopyState::NotChecked => left.push(copy),
                            CopyState::Same => found.compared += 1,
                            _ => {
                                found.compared += 1;
                                suspects.push((copy.0, copy.1.offset));
                            }
                        }
                    }
                    // One that can't tell anything now is asked again the next day
                    if left.len() == before {
                        found.skipped += left.len() as u64;
                        left.clear();
                    }
                    *copies = left;
                }
                self.step().await;
            }

            // What the nodes have said may be old by now
            let missing: BTreeMap<_, _> =
                check.shelves.iter().map(|(shelf, found)| (*shelf, found.missing)).collect();
            let mut judged = HashSet::new();
            for (owner, offset) in suspects {
                // Together with another copy of its chunk
                if judged.contains(&offset) {
                    continue;
                }
                self.step().await;
                let mend = self.suspect_mend(&owner, offset, &mut check.shelves, &mut judged);
                if let Err(error) = mend.await {
                    self.note_problem();
                    tracing::warn!(%owner, %offset, %error, "can't replace a bad copy");
                }
            }
            for (shelf, found) in &check.shelves {
                let is_much = |missing: u64| missing >= MANY && missing * 10 > found.compared;
                if is_much(found.missing) && !is_much(missing[shelf]) {
                    self.note_problem();
                    let ShelfCheck { compared, missing, .. } = found;
                    tracing::error!(%shelf, compared, missing, "a shelf has lost much of its data: look at its disk");
                }
            }
            note(&done, &check.shelves);
            // Only now: whoever goes on from here doesn't look at these again
            if is_done {
                break;
            }
            self.again.call(async || self.catalog.check_save(&check).await).await?;
            if started.elapsed() >= self.options.interval {
                return Ok(());
            }
        }
        for shelf in self.view().shelves.keys() {
            check.shelves.entry(*shelf).or_default();
        }
        self.again.call(async || self.catalog.check_end(&check, now_ms()).await).await?;
        let done = self.again.call(async || self.catalog.check_list().await).await?;
        note(&done, &BTreeMap::new());
        let sum = |count: fn(&ShelfCheck) -> u64| check.shelves.values().map(count).sum::<u64>();
        let bad = sum(ShelfCheck::bad);
        let (compared, skipped, mended) =
            (sum(|found| found.compared), sum(|found| found.skipped), sum(|found| found.mended));
        tracing::info!(compared, skipped, bad, mended, "compared all copies with the catalog");
        Ok(())
    }

    /// Replaces a copy that a node has found to be bad, if that is still so, and the other bad
    /// ones of its chunk. All that it has counted are `judged` then.
    async fn suspect_mend(
        &self,
        owner: &ChunkOwner,
        offset: Offset,
        checks: &mut BTreeMap<ShelfId, ShelfCheck>,
        judged: &mut HashSet<Offset>,
    ) -> Result<(), Error> {
        let find = async || self.catalog.chunk_find(owner, offset).await;
        // It was moved or deleted
        let Some(chunk) = self.again.call(find).await? else { return Ok(()) };

        // Asks the nodes again, also about the other copies: none of them may be worse
        let mut bad = Vec::new();
        for offset in chunk.offsets.iter().copied() {
            let copy = ExpectedCopy { offset, crc32c: chunk.crc32c };
            let mut state = CopyState::NotChecked;
            for attempt in 1..=ATTEMPTS {
                let answer = self.nodes.patient().chunk_check(offset.shelf, &[copy]).await;
                state = answer.ok().and_then(|states| states.first().copied()).unwrap_or_default();
                if state != CopyState::Unreadable {
                    break;
                }
                // Once may be bad luck
                if attempt < ATTEMPTS {
                    sleep(PAUSE).await;
                }
            }
            let found = checks.entry(offset.shelf).or_default();
            match state {
                CopyState::Same | CopyState::NotChecked => continue,
                CopyState::Damaged | CopyState::Unreadable => found.damaged += 1,
                CopyState::Other => found.other += 1,
                CopyState::Missing => found.missing += 1,
            }
            tracing::warn!(%owner, %offset, ?state, "a copy is bad");
            judged.insert(offset);
            bad.push(offset);
        }

        // The others of its group restore a volume as a whole
        let is_grouped = |offset: &Offset| self.survey.borrow().is_grouped(VolumeKey::from(*offset));
        let (grouped, single): (Vec<_>, Vec<_>) = bad.into_iter().partition(is_grouped);
        for offset in grouped {
            self.known.set(offset.into(), Known::damaged());
            checks.entry(offset.shelf).or_default().mended += 1;
        }
        if single.is_empty() {
            return Ok(());
        }
        // Reads a good copy, writes new ones, and only then changes the record, if it still has
        // the same copies. If none can be read, nothing changes
        self.bad.replace(single.iter().copied().collect());
        let repaired = self.chunk_repair(owner, (&chunk, u64::MAX), chunk.offsets.len()).await;
        self.bad.take();
        repaired?;
        for offset in single {
            let find = async || self.catalog.chunk_find(owner, offset).await;
            if self.again.call(find).await?.is_none() {
                checks.entry(offset.shelf).or_default().mended += 1;
            }
        }
        Ok(())
    }
}
