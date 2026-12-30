//! How damage is found in data that nobody reads.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Range;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_shelf::VolumeParser;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::restored::PIECE;
use crate::survey::Known;

/// How often a node may fail to read the same bytes.
const ATTEMPTS: u32 = 3;
/// How long to wait before it is asked again.
const PAUSE: Duration = Duration::from_secs(1);

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Reads the volumes whose turn it is, and notes which are damaged. Stops after a while,
    /// for the other work, and goes on in the next round.
    pub(crate) async fn check_all(&self) {
        let start = Instant::now();
        for (turn, volume) in self.volumes_to_check() {
            self.step().await;
            if start.elapsed() >= self.options.repair_interval {
                return;
            }
            // It may be deleted by now
            if self.survey.borrow().volume(volume.key).is_none() || !self.can_ask(volume.key.shelf) {
                continue;
            }
            match self.volume_check(&volume).await {
                Ok(()) => {}
                Err(error @ Error::Damaged { .. }) => self.note_unknown(&volume, &error),
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(volume = %volume.key, %error, "can't check a volume");
                    continue;
                }
            }
            self.checked.borrow_mut().insert(volume.key, turn);
        }
    }

    /// Returns the volumes whose last turn was not the present one, with this, and first
    /// those that have waited for the longest time.
    fn volumes_to_check(&self) -> Vec<(u64, VolumeInfo)> {
        let survey = self.survey.borrow();
        let mut checked = self.checked.borrow_mut();
        checked.retain(|key, _| survey.volume(*key).is_some() || !survey.volumes.contains_key(&key.shelf));
        let mut due = Vec::new();
        for volume in survey.volumes.values().flat_map(|volumes| volumes.values()) {
            let is_over = match self.known.get(volume.key) {
                Some(Known::Damaged { .. }) => true,
                // The others of a group may need it, whatever is in it
                Some(Known::Unused { .. }) => !survey.is_grouped(volume.key),
                _ => false,
            };
            if is_over || !volume.closed_ms.is_some_and(|closed_ms| self.is_old(closed_ms)) {
                continue;
            }
            let turn = turn(volume.key, self.options.check_interval);
            // Nobody knows about the first one, but the next one comes
            let last = *checked.entry(volume.key).or_insert(turn);
            if last != turn {
                due.push((last, turn, *volume));
            }
        }
        due.sort_by_key(|(last, ..)| *last);
        due.into_iter().map(|(_, turn, volume)| (turn, volume)).collect()
    }

    /// Reads all of a volume. Returns [`Error::Damaged`] if something is wrong with it.
    async fn volume_check(&self, volume: &VolumeInfo) -> Result<(), Error> {
        let VolumeInfo { key, length, kind, .. } = *volume;
        let damaged = |reason: String| Error::Damaged { volume: key, reason };
        let mut parser = VolumeParser::new(key.shelf, key.volume, length);
        let mut start = 0;
        while start < length {
            let end = length.min(start + PIECE);
            self.rate.take(end - start).await;
            let bytes = self.piece_read(key, start..end).await?;
            start = end;
            // The node checks parity itself
            if kind == VolumeKind::Data {
                parser.push(&bytes);
                while parser.next_chunk().map_err(|error| damaged(error.to_string()))?.is_some() {}
            }
        }
        if kind == VolumeKind::Data && !parser.is_done() {
            return Err(damaged("something is missing at the end".to_owned()));
        }
        Ok(())
    }

    /// Reads some bytes of a volume. If the node can't, but does other things, the disk is to
    /// blame.
    async fn piece_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error> {
        let mut attempt = 1;
        // That something can't be read doesn't mean that the node can't do anything
        let nodes = self.nodes.patient();
        let reason = loop {
            match nodes.volume_read(volume, range.clone()).await {
                Err(Error::Node(reason)) if attempt == ATTEMPTS => break reason,
                Err(Error::Node(_)) => attempt += 1,
                result => return result,
            }
            sleep(PAUSE).await;
        };
        nodes.volume_list(volume.shelf).await?;
        Err(Error::Damaged { volume, reason })
    }
}

/// Returns a number that changes once in each interval, for each volume at another time. It
/// doesn't depend on when a compactor was started.
fn turn(volume: VolumeKey, interval: Duration) -> u64 {
    let interval = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX).max(1);
    let mut hasher = DefaultHasher::new();
    volume.hash(&mut hasher);
    now_ms().saturating_add(hasher.finish() % interval) / interval
}
