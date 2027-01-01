//! How all chunks are found that the catalog lists.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::select;
use futures_util::stream;
use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::ExpiryRule;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Read;
use ouroblob_catalog::WalkPage;
use ouroblob_group::Scheme;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::DRAINED_FORMAT;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfState;
use ouroblob_meta::now_ms;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeList;
use crate::compactor::Risks;
use crate::free::PAUSE_EVERY;
use crate::spread::Layout;
use crate::spread::MAX_MISPLACED;
use crate::spread::Misplaced;
use crate::survey::Known;
use crate::view::Leaving;
use crate::view::Presence;

/// How many records are listed at once.
pub(crate) const PAGE: usize = 1000;
/// How many objects are looked at at the same time.
const OBJECTS: usize = 64;
/// How many chunks of a part are repaired at the same time, and how many parts of an object
/// are looked at.
const CHUNKS: usize = 8;

/// The format that the cluster must have before anything is deleted because it is old.
const EXPIRY_FORMAT: u32 = 2;

/// What to do with the chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Aim {
    /// Repair those with only one copy left.
    LastCopies,
    /// Repair nothing, and only find out what the damaged volumes have.
    List,
    /// Repair all that need it, and find out what the damaged volumes have.
    All,
}

/// What is the same for all that is found in a bucket.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Walk<'a> {
    aim: Aim,
    /// The shelves that were lost when it began.
    lost: &'a BTreeSet<ShelfId>,
    listed: &'a Listed,
    /// Whether all records could be read so far.
    pub(crate) is_complete: &'a Cell<bool>,
    /// How many chunks have too few copies, as there are no nodes for more.
    short: &'a Cell<u64>,
    /// How many could not be repaired, and how many records not be read.
    failed: &'a Cell<u64>,
    unread: &'a Cell<u64>,
    /// How many have copies that should be in another zone.
    misplaced: &'a Cell<u64>,
    /// How many have several copies on one node.
    sharing: &'a Cell<u64>,
    /// How many would be gone if one zone was lost, though there are several.
    in_one_zone: &'a Cell<u64>,
    has_zones: bool,
    /// The zones that have nodes.
    zones: &'a BTreeSet<String>,
    /// The name of the bucket, or the id of a namespace with keys of users.
    pub(crate) bucket: &'a str,
    /// How many copies its chunks should have.
    pub(crate) replicas: usize,
}

impl Walk<'_> {
    /// Whether somebody wants to know which places are used.
    pub(crate) fn is_looking_for_places(&self) -> bool {
        !self.listed.is_empty()
    }

    /// Notes chunks that are used where they are.
    pub(crate) fn note(&self, chunks: &[Chunk]) {
        self.listed.note(chunks);
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Looks at the copies of all chunks, and repairs them. Also deletes the parts that belong
    /// to nothing. Returns whether it got to the end before more shelves than these were
    /// `lost`.
    pub(crate) async fn walk(&self, aim: Aim, lost: &BTreeSet<ShelfId>) -> Result<bool, Error> {
        // If it fails now, this only repairs
        let began = Instant::now();
        _ = self.guards_check(began).await;
        // Deletes the records that nobody can find any more. If it fails, all others are still
        // looked at. It stops when more shelves are lost
        if aim == Aim::All {
            let clean = async {
                let age = self.options.min_age;
                let results = [self.catalog.bucket_clean(age).await, self.catalog.part_clean(age).await];
                for error in results.into_iter().filter_map(Result::err) {
                    self.note_problem();
                    tracing::warn!(%error, "can't delete the records that belong to nothing");
                }
            };
            let watch = async {
                while !self.are_more_lost(lost) {
                    sleep(PAUSE_EVERY).await;
                    self.pause().await;
                }
            };
            select(pin!(clean), pin!(watch)).await;
        }

        let damaged = if aim == Aim::LastCopies { Vec::new() } else { self.known.damaged() };
        let (listed, mut settled) = (Listed::default(), BTreeMap::new());
        listed.volumes.borrow_mut().extend(damaged.into_iter().map(|volume| (volume, false)));
        // The shelves that no new record can list any more
        if aim == Aim::All {
            for (shelf, leaving) in &self.view().leaving {
                if !leaving.is_drained && self.is_settled(*shelf, leaving).await {
                    listed.shelves.borrow_mut().insert(*shelf, false);
                    settled.insert(*shelf, *leaving);
                }
            }
        }
        let (is_complete, short) = (Cell::new(true), Cell::new(0));
        let (failed, unread) = (Cell::new(0), Cell::new(0));
        let (misplaced, in_one_zone, sharing) = (Cell::new(0), Cell::new(0), Cell::new(0));
        let has_zones = self.view().has_zones();
        let zones = self.view().nodes.iter().map(|node| node.record.zone.clone()).collect();
        if aim == Aim::All {
            self.misplaced.take();
        }

        // Notes the chunks of all parts. A list of uploads leaves out those that somebody has
        // begun to complete, and may go on with
        let mut last = None;
        while !listed.is_empty() {
            self.pause().await;
            let page = match self.again.call(async || self.catalog.part_chunks(last, PAGE).await).await {
                Ok(page) => page,
                Err(error @ CatalogError::Meta(MetaError::Invalid { .. })) => {
                    self.note_problem();
                    tracing::error!(%error, "can't read a part, so nobody knows what is used");
                    is_complete.set(false);
                    break;
                }
                Err(error) => return Err(error.into()),
            };
            page.iter().for_each(|(.., chunks)| listed.note(chunks));
            match page.last() {
                Some((upload, number, _)) if page.len() == PAGE => last = Some((*upload, *number)),
                _ => break,
            }
        }

        if aim == Aim::All {
            self.clocks_apart.set(false);
        }
        // Whoever still uses an older gateway can neither see the rules nor remove them
        let format = self.cluster.config_get(CLUSTER_FORMAT).await;
        // Nor may anything go in this round once a clock is wrong
        let may_expire = Cell::new(aim == Aim::All && format.is_ok_and(|format| format >= EXPIRY_FORMAT));
        let buckets = self.all_buckets().await?;
        if !buckets.damaged.is_empty() {
            is_complete.set(false);
        }
        let all = Walk {
            aim,
            lost,
            listed: &listed,
            is_complete: &is_complete,
            short: &short,
            failed: &failed,
            unread: &unread,
            misplaced: &misplaced,
            in_one_zone: &in_one_zone,
            sharing: &sharing,
            has_zones,
            zones: &zones,
            bucket: "",
            replicas: 0,
        };
        for (bucket, record) in buckets.found {
            let expired = Expired { bucket: &bucket, counts: RefCell::default() };
            let has_rules = record.expiry.iter().any(|rule| rule.is_enabled);
            let walk = Walk { bucket: &bucket, replicas: record.replicas as usize, ..all };

            // The uploads and all their parts. First, as one can become an object in the meantime
            let (mut start, mut is_done) = (None, aim == Aim::List);
            while !is_done {
                if !self.may_go_on(walk).await {
                    return Ok(false);
                }
                let list = async || self.catalog.upload_walk(record.id, start.as_deref(), PAGE).await;
                let page = self.again.call(list).await?;
                page.damaged.iter().for_each(|error| self.note_unread(walk, error));
                for upload in page.found {
                    // Asks the clocks again after a while
                    let time = if may_expire.get() && has_rules { self.agreed_ms().await } else { None };
                    may_expire.set(may_expire.get() && (time.is_some() || !has_rules));
                    if let Some(now_ms) = time
                        && let Some(rule) = record.upload_expiry(&upload.name, &upload.record, now_ms)
                    {
                        let expire = async || {
                            self.catalog.upload_expire(&bucket, &upload.name, upload.id, now_ms).await
                        };
                        if self.unless_unread(walk, self.again.call(expire).await)? == Some(true) {
                            expired.note(rule, format_args!("upload {} of {}", upload.id, upload.name));
                            continue;
                        }
                    }
                    let mut start = None;
                    loop {
                        let list = async || self.catalog.part_walk(upload.id, start.as_deref(), PAGE).await;
                        let page = self.again.call(list).await?;
                        page.damaged.iter().for_each(|error| self.note_unread(walk, error));
                        for (number, record) in &page.found {
                            let owner = ChunkOwner::part(upload.id, *number)?;
                            self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
                        }
                        start = page.next;
                        if start.is_none() {
                            break;
                        }
                    }
                }
                start = page.next;
                is_done = start.is_none();
            }

            // The objects, and the parts of those that were uploaded
            let mut start = None;
            loop {
                if !self.may_go_on(walk).await {
                    return Ok(false);
                }
                let list = async || self.catalog.object_walk(record.id, start.as_deref(), PAGE).await;
                let page = self.again.call(list).await?;
                page.damaged.iter().for_each(|error| self.note_unread(walk, error));
                let (record, expired) = (&record, &expired);
                let time = if may_expire.get() && has_rules { self.agreed_ms().await } else { None };
                may_expire.set(may_expire.get() && (time.is_some() || !has_rules));
                let repairs = page.found.iter().map(|(name, object)| async move {
                    if let Some(now_ms) = time
                        && let Some(rule) = record.object_expiry(name, object, now_ms)
                    {
                        let expire = async || self.catalog.object_expire(walk.bucket, name, now_ms).await;
                        if self.unless_unread(walk, self.again.call(expire).await)? == Some(true) {
                            expired.note(rule, format_args!("object {name}"));
                            return Ok(());
                        }
                    }
                    let (upload, parts) = match &object.contents {
                        Contents::Chunks(chunks) => {
                            let owner = ChunkOwner::object(record.id, name)?;
                            self.chunks_repair(walk, &owner, chunks, object.created_ms).await;
                            return Ok(());
                        }
                        // The parts are noted already
                        Contents::Parts { .. } if aim == Aim::List => return Ok(()),
                        Contents::Parts { upload, parts } => (*upload, parts),
                    };
                    let looks = parts.iter().map(|part| async move {
                        let get = async || self.catalog.part_get(upload, part, Read::Fresh).await;
                        let found = self.unless_unread(walk, self.again.call(get).await)?;
                        // It is gone if the object is
                        let is_there = !matches!(found, Some(None));
                        if let Some(Some(record)) = found {
                            let owner = ChunkOwner::part(upload, part.number)?;
                            self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
                        }
                        Ok::<_, Error>(is_there)
                    });
                    let looks = pin!(stream::iter(looks).buffer_unordered(CHUNKS));
                    let has_any = looks.try_fold(false, async |any, is_there| Ok(any || is_there)).await?;
                    if has_any || aim != Aim::All {
                        return Ok(());
                    }
                    let age = self.options.min_age;
                    let drop = async || self.catalog.object_drop_empty(walk.bucket, name, age).await;
                    if self.unless_unread(walk, self.again.call(drop).await)?.unwrap_or(false) {
                        let (bucket, id) = (walk.bucket, object.id);
                        tracing::warn!(bucket, name, %id, "deleted an object that had lost all its parts");
                    }
                    Ok::<_, Error>(())
                });
                pin!(stream::iter(repairs).buffer_unordered(OBJECTS)).try_collect::<()>().await?;
                start = page.next;
                if start.is_none() {
                    break;
                }
            }
        }

        if !self.values_walk(all).await? {
            return Ok(false);
        }

        if short.get() > 0 {
            let chunks = short.get();
            tracing::warn!(chunks, "there are too few nodes with room for all copies of some chunks");
        }
        if aim == Aim::All {
            let scheme = self.scheme().await.ok().flatten();
            // Those whose data has moved to others are only still there
            let is_sharing = |group: &&Rc<GroupRecord>| {
                self.view().share_node(group.volumes().map(|volume| volume.shelf))
                    && !self.group_sources(group, true).is_empty()
            };
            let groups = self.survey.borrow().all_groups();
            // Those that should be written anew, and can't be for now
            let is_waiting = |group: &&Rc<GroupRecord>| {
                (self.group_lost(group) > 0 || self.has_damaged(group) || self.is_leaving(group))
                    && self.can_wait(group)
                    && !self.group_sources(group, true).is_empty()
            };
            let has_nodes = scheme.is_none_or(|scheme| {
                self.group_begin(scheme, self.options.group_volume, false, false).is_some()
            });
            let groups_waiting = if has_nodes { 0 } else { groups.iter().filter(is_waiting).count() as u64 };
            let stats = CompactorStats {
                checked_ms: now_ms(),
                chunks_short: short.get(),
                chunks_failed: failed.get(),
                records_unread: unread.get(),
                keeps_copies: scheme.is_some_and(|scheme| self.layout(scheme) == Layout::Copies),
                clocks_apart: self.clocks_apart.get(),
                chunks_sharing: sharing.get(),
                groups_sharing: groups.iter().filter(is_sharing).count() as u64,
                groups_waiting,
            };
            if groups_waiting > 0 {
                self.note_problem();
                let needed = scheme.map_or(0, Scheme::volumes);
                tracing::warn!(
                    groups = groups_waiting,
                    "some groups lack a volume or should leave a shelf, and wait: there are fewer than {needed} nodes with room"
                );
            }
            if stats.chunks_sharing + stats.groups_sharing > 0 {
                let (chunks, groups) = (stats.chunks_sharing, stats.groups_sharing);
                tracing::warn!(
                    chunks,
                    groups,
                    "a node has several copies or volumes that would be lost with it"
                );
            }
            self.found.set(Some(stats));
            // The same for the groups, whose volumes were just listed
            let view = self.view();
            let mut risks = Risks { chunks_in_one_zone: in_one_zone.get(), ..Risks::default() };
            for group in self.survey.borrow().groups.values() {
                let shelves = || group.volumes().map(|volume| volume.shelf);
                let away = shelves().filter(|shelf| !view.shelves.contains_key(shelf)).count();
                risks.groups_unreadable += u64::from(away > group.parity.len());
                let is_safe = !has_zones || view.zones.is_safe(shelves(), group.data.len());
                risks.groups_unsafe += u64::from(!is_safe);
            }
            self.risks.set(Some(risks));
            // Only people look at it, and the next one tells it again
            if let Err(error) = self.cluster.compactor_report(stats).await {
                tracing::debug!(%error, "can't tell how the copies are");
            }
        }
        if misplaced.get() > 0 {
            let chunks = misplaced.get();
            tracing::info!(chunks, "some chunks have too many copies in one zone, and move slowly");
        }
        // Notes what was found out about damaged volumes. A record that can't be read may list
        // anything
        if aim != Aim::LastCopies && is_complete.get() && self.guards_check(began).await.is_ok() {
            // Older versions don't know that state, and go on writing to nodes that they last heard
            // of long ago
            let format = async || self.cluster.config_get(CLUSTER_FORMAT).await.map_err(Error::Cluster);
            let mut shelves = listed.shelves.into_inner();
            if !shelves.is_empty() && format().await? < DRAINED_FORMAT {
                tracing::warn!("no shelf counts as drained before the upgrade of the cluster is finished");
                shelves.clear();
            }
            for (shelf, is_listed) in shelves {
                let is_grouped = {
                    let survey = self.survey.borrow();
                    survey.has_unread_groups || survey.grouped.keys().any(|volume| volume.shelf == shelf)
                };
                let leaving = settled[&shelf];
                // Its node may have written to it in the meantime
                if is_listed || is_grouped || !self.is_settled(shelf, &leaving).await {
                    continue;
                }
                // It may have been used again since the walk began, whatever its state is now
                let Leaving { uuid, version, .. } = leaving;
                match self.cluster.shelf_replace_state(uuid, version, ShelfState::Drained).await {
                    Ok(true) => {
                        tracing::info!(%shelf, "nothing needs the shelf any more, so its disk can go")
                    }
                    Ok(false) => {}
                    Err(error) => {
                        self.note_problem();
                        tracing::warn!(%shelf, %error, "can't tell that nothing needs the shelf any more");
                    }
                }
            }
            for (volume, is_listed) in listed.volumes.into_inner() {
                // It may have come back meanwhile
                let Some(Known::Damaged { unlisted_since, is_lost, .. }) = self.known.get(volume) else {
                    continue;
                };
                let since = unlisted_since.unwrap_or_else(Instant::now);
                let known = Known::Damaged {
                    unlisted_since: (!is_listed).then_some(since),
                    is_unused: !is_listed && since.elapsed() >= self.options.delete_delay,
                    is_lost,
                };
                self.known.set(volume, known);
            }
            self.listed.set(Some(Instant::now()));
        }
        Ok(true)
    }

    /// Whether whatever was written to a shelf that should become empty is so old that no new
    /// record can list it, and nothing more will be written to it.
    async fn is_settled(&self, shelf: ShelfId, leaving: &Leaving) -> bool {
        let age = self.options.min_age;
        // Clients that can't reach the store either may still write to it for a moment
        if self.shelves.presence(shelf) != Presence::Here {
            // A node that is just coming back may have read the state of before
            let is_noticed = leaving.since.elapsed() >= self.options.settle_time;
            return is_noticed && self.shelves.is_away_for(shelf, age);
        }
        // Its node must know that it gets nothing more
        let Ok(VolumeList { volumes, is_closed: true }) = self.nodes.volume_list(shelf).await else {
            return false;
        };
        // A newer version may have written what no record that is known here lists. So each volume
        // must have been read, and nothing in it can be in use
        let is_unused = |volume: &VolumeInfo| {
            let known = self.known.get(volume.key);
            volume.kind == VolumeKind::Parity
                || matches!(known, Some(Known::Unused { .. } | Known::Damaged { .. }))
        };
        volumes.iter().all(|volume| match volume.closed_ms {
            Some(closed_ms) => self.is_old(closed_ms) && is_unused(volume),
            // Nobody can read it
            None => volume.is_abandoned && leaving.since.elapsed() >= age,
        })
    }

    /// Returns all buckets that can be read. What is in the others is left alone.
    pub(crate) async fn all_buckets(&self) -> Result<WalkPage<(String, BucketRecord)>, Error> {
        let mut all = WalkPage { found: Vec::new(), damaged: Vec::new(), next: None };
        loop {
            let walk = async || self.catalog.bucket_walk(all.next.as_deref(), PAGE).await;
            let page = self.again.call(walk).await?;
            for error in &page.damaged {
                self.note_problem();
                tracing::error!(%error, "can't read a bucket, so nobody looks after its data");
            }
            all.found.extend(page.found);
            all.damaged.extend(page.damaged);
            all.next = page.next;
            if all.next.is_none() {
                return Ok(all);
            }
        }
    }

    /// Notes that a record can't be read. The others are still looked at.
    pub(crate) fn note_unread(&self, walk: Walk<'_>, error: &CatalogError) {
        walk.is_complete.set(false);
        walk.unread.set(walk.unread.get() + 1);
        self.note_problem();
        tracing::error!(bucket = walk.bucket, %error, "can't read a record, so nobody looks after its data");
    }

    /// Returns nothing if a record can't be read, which is noted. Other errors stop a walk.
    fn unless_unread<T>(&self, walk: Walk<'_>, read: Result<T, CatalogError>) -> Result<Option<T>, Error> {
        match read {
            Ok(found) => Ok(Some(found)),
            Err(error @ CatalogError::Meta(MetaError::Invalid { .. })) => {
                self.note_unread(walk, &error);
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Does what can't wait. Returns whether to go on with the next page.
    pub(crate) async fn may_go_on(&self, walk: Walk<'_>) -> bool {
        self.pause().await;
        !self.are_more_lost(walk.lost)
    }

    /// Repairs the chunks of a record. One that fails doesn't stop the others.
    pub(crate) async fn chunks_repair(
        &self,
        walk: Walk<'_>,
        owner: &ChunkOwner,
        chunks: &[Chunk],
        created_ms: u64,
    ) {
        walk.listed.note(chunks);
        if walk.aim == Aim::List {
            return;
        }
        // Whether its writer knows about it, and has written all copies that it is going to
        let age = Duration::from_millis(now_ms().saturating_sub(created_ms));
        if age < self.options.settle_time {
            let mut offsets = chunks.iter().flat_map(|chunk| &chunk.offsets);
            if offsets.any(|offset| {
                self.survey.borrow().is_abandoned(VolumeKey::from(*offset))
                    || self.view().leaving.contains_key(&offset.shelf)
            }) {
                self.has_young.set(true);
            }
            return;
        }
        // Those in groups are restored, so they need no copies
        let is_grouped = |chunk: &&Chunk| {
            chunk.offsets.iter().any(|offset| self.survey.borrow().is_grouped(VolumeKey::from(*offset)))
        };
        // The clock of whoever has written it may not be right
        let margin = u64::try_from(self.options.repair_after.as_millis()).unwrap_or(u64::MAX);
        let written_ms = created_ms.saturating_add(margin);
        let is_meant = |chunk: &&Chunk| walk.aim == Aim::All || self.copies_left(chunk, written_ms) <= 1;
        // The server that has an archive looks after it
        let is_ours = |chunk: &&Chunk| !is_grouped(chunk) && !self.is_archived(chunk);
        let meant = chunks.iter().filter(|chunk| is_ours(chunk) && is_meant(chunk));
        let repairs = meant.map(|chunk| async move {
            if self.copies_left(chunk, written_ms) >= walk.replicas
                && chunk.offsets.len() == self.copies_left(chunk, written_ms)
            {
                // All are there. But a disk may have moved to a node with another copy, or some may
                // be in a zone with two more than another one has
                let view = self.view();
                let shelves = chunk.offsets.iter().map(|offset| offset.shelf);
                if walk.has_zones && walk.replicas > 1 && !view.zones.is_safe(shelves, 1) {
                    walk.in_one_zone.set(walk.in_one_zone.get() + 1);
                }
                let in_zone = |zone: &str| {
                    chunk.offsets.iter().filter(|offset| view.zones.get(offset.shelf) == Some(zone)).count()
                };
                let crowded =
                    chunk.offsets.iter().filter_map(|offset| view.zones.get(offset.shelf)).map(in_zone);
                let most = crowded.max().unwrap_or_default();
                let is_sharing = view.share_node(chunk.offsets.iter().map(|offset| offset.shelf));
                let is_known = chunk.offsets.iter().all(|offset| view.zones.get(offset.shelf).is_some());
                let is_crowded = is_known && walk.zones.iter().any(|zone| in_zone(zone) + 2 <= most);
                if walk.aim == Aim::All && (is_sharing || is_crowded) {
                    walk.sharing.set(walk.sharing.get() + u64::from(is_sharing));
                    walk.misplaced.set(walk.misplaced.get() + u64::from(is_crowded));
                    let mut misplaced = self.misplaced.borrow_mut();
                    // The others leave room for those that a single node can lose
                    let most = if is_sharing { 2 * MAX_MISPLACED } else { MAX_MISPLACED };
                    if misplaced.len() < most {
                        let (owner, chunk) = (owner.clone(), chunk.clone());
                        misplaced.push(Misplaced { owner, chunk, written_ms, is_sharing });
                    }
                }
                return;
            }
            let _slot = self.chunk_slots.take().await;
            // The next walk begins at once if this ends early
            if !self.may_go_on(walk).await {
                return;
            }
            match self.chunk_repair(owner, (chunk, written_ms), walk.replicas).await {
                Ok(true) => {}
                Ok(false) => {
                    self.note_problem();
                    walk.short.set(walk.short.get() + 1);
                }
                Err(error) => {
                    self.note_problem();
                    walk.failed.set(walk.failed.get() + 1);
                    tracing::warn!(%owner, %error, "can't repair a chunk");
                }
            }
        });
        stream::iter(repairs).buffer_unordered(CHUNKS).collect::<()>().await;
    }
}

/// What the rules of a bucket have deleted. The log has the sum of each of them once this is
/// dropped, also if the walk ends early.
struct Expired<'a> {
    bucket: &'a str,
    /// By the ids of the rules.
    counts: RefCell<BTreeMap<String, u64>>,
}

impl Expired<'_> {
    fn note(&self, rule: &ExpiryRule, what: std::fmt::Arguments<'_>) {
        let (bucket, rule) = (self.bucket, &rule.id);
        tracing::debug!(bucket, rule, "deleted the old {what}");
        *self.counts.borrow_mut().entry(rule.clone()).or_default() += 1;
    }
}

impl Drop for Expired<'_> {
    fn drop(&mut self) {
        for (rule, count) in self.counts.take() {
            tracing::info!(
                bucket = self.bucket,
                rule,
                count,
                "deleted old objects and uploads, as a rule says"
            );
        }
    }
}

/// Finds out which of some volumes and shelves no record of the catalog lists.
///
/// They must have been old enough before it begins that no new record can list them. A
/// chunk that a record lists goes to no other record, so each record must be seen once.
#[derive(Debug, Default)]
struct Listed {
    volumes: RefCell<BTreeMap<VolumeKey, bool>>,
    shelves: RefCell<BTreeMap<ShelfId, bool>>,
}

impl Listed {
    /// Whether there is nothing to find out.
    fn is_empty(&self) -> bool {
        self.volumes.borrow().is_empty() && self.shelves.borrow().is_empty()
    }

    /// Notes the chunks of a record.
    fn note(&self, chunks: &[Chunk]) {
        if self.is_empty() {
            return;
        }
        let (mut volumes, mut shelves) = (self.volumes.borrow_mut(), self.shelves.borrow_mut());
        for offset in chunks.iter().flat_map(|chunk| &chunk.offsets) {
            volumes.entry(VolumeKey::from(*offset)).and_modify(|is_listed| *is_listed = true);
            shelves.entry(offset.shelf).and_modify(|is_listed| *is_listed = true);
        }
    }
}
