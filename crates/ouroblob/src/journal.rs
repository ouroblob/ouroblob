use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::SystemTime;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::LocalBoxFuture;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::FuturesOrdered;
use futures_util::stream::LocalBoxStream;
use ouroblob_meta::HIDDEN;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::Uuid;

use crate::Error;
use crate::Ouroblob;
use crate::Record;
use crate::Result;
use crate::object::time;
use crate::ouroblob::Inner;

/// Stands between the name of a journal and the numbers of its entries. For the next number, Oxia
/// takes whatever key comes last there, so those of others must never get in between, such as
/// those of `log-1` between those of `log`.
const KIND: &str = ":journal";
/// The most bytes in a record.
const MAX_RECORD: usize = 8 << 20;
/// The most bytes in a bundle with its table, unless it has only one record. It is one chunk.
const MAX_BUNDLE: usize = 8 << 20;
/// The most records in a bundle, however small they are.
const MAX_RECORDS: usize = 1 << 16;
/// The first byte of a bundle: how the rest is stored. The number of records follows, then the
/// length of each, all with four bytes, the lowest first, and then the records.
const FORMAT: u8 = 1;
/// How long after a bundle the same one can still come again. Oxia takes no condition with a
/// sequence, so a client that has lost an answer can't rule it out.
const TWICE_MS: u64 = 10 * 60 * 1000;
/// How many entries are looked up at once.
const PAGE: usize = 256;
/// How many bundles are read at the same time.
const AHEAD: usize = 4;
/// How soon to look whether there is something new, if nobody says so: at first, and at last.
/// It can get lost while the connection to Oxia is made.
const LOOK_AFTER: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(30)];

/// The records that wait to be written, by the name of their journal. As long as there is an
/// entry, a task writes them.
pub(crate) type Journals = RefCell<BTreeMap<Rc<str>, VecDeque<Waiting>>>;

/// A record that waits to be written.
pub(crate) struct Waiting {
    record: Bytes,
    answer: oneshot::Sender<Result<Sequence>>,
}

/// The number of a record in its journal. Those of later records are higher, but some can be
/// left out.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Sequence(pub u64);

impl Sequence {
    /// Before all records: reading from here begins with the first one that is still there.
    pub const START: Self = Self(0);
    /// After all records: following from here only yields new ones.
    pub const END: Self = Self(u64::MAX);
}

impl From<u64> for Sequence {
    fn from(number: u64) -> Self {
        Self(number)
    }
}

impl fmt::Display for Sequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A record of a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Its number.
    pub sequence: Sequence,
    /// When it was stored, by the clock of Oxia.
    pub time: SystemTime,
    /// What was appended. It shares its memory with the records that were stored together with it,
    /// up to 8 MiB, so copy it to keep it for long.
    pub value: Bytes,
}

/// Records with growing numbers. There is no need to create it: it begins with its first record.
///
/// All keys that begin with its name and `:journal-` belong to it.
#[derive(Clone)]
pub struct Journal {
    inner: Rc<Inner>,
    name: Rc<str>,
}

impl fmt::Debug for Journal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Journal").field(&self.name).finish()
    }
}

impl Ouroblob {
    /// Returns the journal with this name.
    pub fn journal(&self, name: impl Into<String>) -> Journal {
        Journal { inner: self.0.clone(), name: name.into().into() }
    }
}

/// Waits until a record is stored: see [`Journal::append`].
#[must_use = "nobody knows whether it is stored without waiting for it"]
#[derive(Debug)]
pub struct Append(oneshot::Receiver<Result<Sequence>>);

impl Future for Append {
    type Output = Result<Sequence>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let ended = |_| Err(Error::Unknown("the runtime has ended".to_owned()));
        self.0.poll_unpin(cx).map(|answer| answer.unwrap_or_else(ended))
    }
}

/// The records of a journal, in order: see [`Journal::read`] and [`Journal::follow`]. An error is
/// the last item.
pub struct Entries(LocalBoxStream<'static, Result<Entry>>);

impl fmt::Debug for Entries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Entries")
    }
}

impl Stream for Entries {
    type Item = Result<Entry>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

impl Journal {
    /// Appends a record of up to 8 MiB, and returns its number once it is stored. Whoever sees it
    /// sees all before it.
    ///
    /// The records of a client are stored in the order of these calls, so there is no need to wait
    /// for one before the next: those that wait anyway are stored together. If one fails, those
    /// that wait behind it fail, too. One that nobody waits for any more may be stored or not.
    ///
    /// # Errors
    ///
    /// [`Error::TooLarge`], [`Error::Invalid`] for a name that can't be one, or when it can't be
    /// stored.
    pub fn append(&self, record: impl Into<Bytes>) -> Append {
        let record = record.into();
        let (answer, stored) = oneshot::channel();
        let size = if record.len() > MAX_RECORD {
            Err(Error::TooLarge { limit: MAX_RECORD as u64 })
        } else {
            Ok(())
        };
        if let Err(error) = self.check_name().and(size) {
            _ = answer.send(Err(error));
            return Append(stored);
        }
        let mut journals = self.inner.journals.borrow_mut();
        let waiting = journals.entry(self.name.clone()).or_insert_with(|| {
            spawn(self.clone().write()).detach();
            VecDeque::new()
        });
        waiting.push_back(Waiting { record, answer });
        Append(stored)
    }

    /// Writes what waits, one bundle after the other, until there is nothing any more.
    async fn write(self) {
        loop {
            let (mut table, mut records, mut answers) = (Vec::new(), Vec::new(), Vec::new());
            let mut size = 1 + 4;
            {
                let mut journals = self.inner.journals.borrow_mut();
                let Some(waiting) = journals.get_mut(&self.name) else { return };
                while let Some(next) = waiting.front() {
                    let more = 4 + next.record.len();
                    let is_full = size + more > MAX_BUNDLE || answers.len() == MAX_RECORDS;
                    if is_full && !answers.is_empty() {
                        break;
                    }
                    let Some(Waiting { record, answer }) = waiting.pop_front() else { break };
                    if !answer.is_canceled() {
                        size += more;
                        table.put_u32_le(u32::try_from(record.len()).expect("it is at most 8 MiB"));
                        records.push(record);
                        answers.push(answer);
                    }
                }
                if answers.is_empty() {
                    journals.remove(&self.name);
                    return;
                }
            }
            let mut bundle = BytesMut::with_capacity(size);
            bundle.put_u8(FORMAT);
            bundle.put_u32_le(u32::try_from(answers.len()).expect("there are at most 65536"));
            bundle.put_slice(&table);
            records.drain(..).for_each(|record| bundle.put_slice(&record));
            // The number of the entry is that of its last record
            let count = answers.len() as u64;
            let put = Ouroblob(self.inner.clone()).put(format!("{}{KIND}", self.name), bundle.freeze());
            let put = put.sequence(&*self.name, [count]).or_twice().await;
            let first = put.and_then(|put| {
                let last = self.number(&put.key).and_then(|last| last.checked_sub(count - 1));
                last.ok_or_else(|| Error::Unknown(format!("it is stored as {:?}, without a number", put.key)))
            });
            let error = match first {
                Ok(first) => {
                    for (number, answer) in (first..).zip(answers) {
                        _ = answer.send(Ok(Sequence(number)));
                    }
                    continue;
                }
                Err(error) => error,
            };
            // Or they could be stored without what comes before them
            let behind = self.inner.journals.borrow_mut().remove(&self.name).unwrap_or_default();
            for Waiting { answer, .. } in behind {
                let reason = format!("a record before it could not be stored: {error}");
                _ = answer.send(Err(Error::Unavailable(reason)));
            }
            for answer in answers {
                _ = answer.send(Err(match &error {
                    Error::Unknown(reason) => Error::Unknown(reason.clone()),
                    Error::Unavailable(reason) => Error::Unavailable(reason.clone()),
                    Error::Invalid(reason) => Error::Invalid(reason.clone()),
                    Error::NotSupported(what) => Error::NotSupported(what),
                    error => Error::Unknown(error.to_string()),
                }));
            }
            return;
        }
    }

    /// Reads the records from this number on, or from the next one that there is, up to the last one
    /// that is there when this begins.
    ///
    /// Yields [`Error::Trimmed`] if some of them are gone, unless it begins with
    /// [`Sequence::START`].
    pub fn read(&self, from: Sequence) -> Entries {
        self.entries(from, false)
    }

    /// Like [`Self::read`], and then waits for more. It never ends without an error, after which
    /// another one can go on behind the last record.
    ///
    /// [`Sequence::END`] is the end when this is first asked for a record.
    pub fn follow(&self, from: Sequence) -> Entries {
        self.entries(from, true)
    }

    fn entries(&self, from: Sequence, is_following: bool) -> Entries {
        let reader = Reader {
            journal: self.clone(),
            is_following,
            until: None,
            next: from.0,
            look_from: from.0,
            seen: VecDeque::new(),
            seen_last: HashMap::new(),
            page: VecDeque::new(),
            reads: FuturesOrdered::new(),
            entries: VecDeque::new(),
            lost: None,
            updates: None,
            look_after: LOOK_AFTER[0],
        };
        Entries(
            stream::try_unfold(reader, async |mut reader| {
                Ok(reader.next().await?.map(|entry| (entry, reader)))
            })
            .boxed_local(),
        )
    }

    /// Frees the records before this one. Some of them can stay: the last record is always kept, and
    /// so are those of the ten minutes before the first one that is wanted, and those that were
    /// stored together with others.
    ///
    /// # Errors
    ///
    /// When Oxia fails. Doing it again does no harm.
    pub async fn trim(&self, before: Sequence) -> Result<()> {
        self.check_name()?;
        // Without the last one, the numbers would begin anew
        let Some(last) = self.nearest(u64::MAX, Nearest::AtOrBefore).await? else { return Ok(()) };
        let first = self.nearest(before.0, Nearest::AtOrAfter).await?.unwrap_or(last);
        let end = self.key(self.ten_minutes_before(first).await?);
        let trimmed = self.inner.keys.delete_range(&self.key(0), &end, Some(&self.name)).await;
        trimmed.map_err(|error| Error::Unknown(error.to_string()))
    }

    /// Whether a journal can have this name.
    fn check_name(&self) -> Result<()> {
        // Its entries would be among those of another one
        let is_inside = self.name.contains(&format!("{KIND}-"));
        if self.name.is_empty() || self.name.starts_with(HIDDEN) || is_inside {
            return Err(Error::Invalid(format!("a journal can't have the name {:?}", self.name)));
        }
        Ok(())
    }

    /// Returns the key of the entry whose last record has this number.
    fn key(&self, number: u64) -> String {
        format!("{}{KIND}-{number:020}", self.name)
    }

    /// Returns the number of the last record of an entry, if the key is one of this journal.
    fn number(&self, key: &str) -> Option<u64> {
        let number = key.strip_prefix(&*self.name)?.strip_prefix(KIND)?.strip_prefix('-')?;
        let is_number = number.len() == 20 && number.bytes().all(|byte| byte.is_ascii_digit());
        // The highest one is no number of a record, but the end
        number.parse().ok().filter(|number| is_number && *number < u64::MAX)
    }

    fn place(&self) -> KeyPlace {
        KeyPlace { partition: Some(self.name.to_string()), index: None }
    }

    /// Returns the number of the entry at or next to this one, and its time.
    async fn nearest(&self, number: u64, mut nearest: Nearest) -> Result<Option<(u64, u64)>> {
        let (mut key, order) = (self.key(number), self.inner.keys.order());
        let ends = [self.key(0), self.key(u64::MAX)];
        loop {
            let Some(found) = self.inner.keys.get(&key, nearest, &self.place()).await? else {
                return Ok(None);
            };
            key = found.key;
            if order.compare(&key, &ends[0]).is_lt() || order.compare(&key, &ends[1]).is_gt() {
                return Ok(None);
            }
            if let Some(number) = self.number(&key) {
                return Ok(Some((number, found.version.modified_ms)));
            }
            // Somebody has a key that only looks similar
            nearest = match nearest {
                Nearest::AtOrBefore | Nearest::Before => Nearest::Before,
                _ => Nearest::After,
            };
        }
    }

    /// Returns a number that has all entries of the ten minutes before this one behind it, and no
    /// older ones. The same bundle comes again within that time or never.
    async fn ten_minutes_before(&self, (number, ms): (u64, u64)) -> Result<u64> {
        let oldest = ms.saturating_sub(TWICE_MS);
        // Nobody can read backwards, so this jumps back until it is too far, and halves what is left
        let (mut low, mut high, mut step) = (0, number, 1_u64);
        while low < high {
            let probe = if low > 0 { low + (high - low) / 2 } else { high.saturating_sub(step) };
            step = step.saturating_mul(4);
            match self.nearest(probe, Nearest::AtOrAfter).await? {
                Some((found, ms)) if ms < oldest => low = found + 1,
                _ => high = probe,
            }
        }
        Ok(high)
    }
}

/// Reads the records of a journal.
struct Reader {
    journal: Journal,
    is_following: bool,
    /// The last entry to read. None if it hasn't begun yet.
    until: Option<u64>,
    /// The first number that wasn't yielded, or 0 if whatever there is comes first.
    next: u64,
    /// Where to look for more entries.
    look_from: u64,
    /// The bundles of the last ten minutes: when they were stored, and their pieces.
    seen: VecDeque<(u64, Uuid)>,
    /// When each piece came last.
    seen_last: HashMap<Uuid, u64>,
    /// The entries that were found, but aren't read yet, with their numbers.
    page: VecDeque<(u64, KeyRecord)>,
    reads: FuturesOrdered<LocalBoxFuture<'static, Result<Read>>>,
    /// The records of the bundle that was read last.
    entries: VecDeque<Entry>,
    /// The entry whose data was gone.
    lost: Option<u64>,
    updates: Option<LocalBoxStream<'static, String>>,
    look_after: Duration,
}

/// An entry that was read.
struct Read {
    /// The number of its last record.
    number: u64,
    ms: u64,
    piece: Uuid,
    bundle: Result<Bytes>,
}

impl Reader {
    async fn next(&mut self) -> Result<Option<Entry>> {
        let journal = self.journal.clone();
        let keys = &journal.inner.keys;
        loop {
            if let Some(entry) = self.entries.pop_front() {
                return Ok(Some(entry));
            }
            while self.reads.len() < AHEAD
                && let Some((number, found)) = self.page.pop_front()
            {
                let inner = journal.inner.clone();
                let read = async move {
                    let (key, ms) = (found.key.clone(), found.version.modified_ms);
                    let (record, value) = Record::read(found)?;
                    let [piece] = &value.pieces[..] else {
                        return Err(Error::Unreadable(format!("{key:?} is no entry of a journal")));
                    };
                    let piece = piece.id;
                    let bundle = inner.value_read(value, 0..record.size).bytes().await;
                    Ok(Read { number, ms, piece, bundle })
                };
                self.reads.push_back(read.boxed_local());
            }
            if let Some(read) = self.reads.next().await {
                let Read { number, ms, piece, bundle } = read?;
                let bundle = match bundle {
                    Err(Error::Gone) if self.lost != Some(number) => {
                        // Most likely it was trimmed, and then there is another first one now
                        self.lost = Some(number);
                        (self.reads, self.page) = (FuturesOrdered::new(), VecDeque::new());
                        self.look_from = self.next;
                        continue;
                    }
                    bundle => bundle,
                };
                if self.see(ms, piece) {
                    self.next = number + 1;
                    continue;
                }
                let bundle = bundle?;
                let records = records(&bundle);
                let first =
                    records.as_ref().and_then(|records| (number + 1).checked_sub(records.len() as u64));
                let (Some(records), Some(first)) = (records, first) else {
                    let key = journal.key(number);
                    return Err(Error::Unreadable(format!("{key:?} is no entry of a journal")));
                };
                if self.next > 0 && first > self.next {
                    return Err(Error::Trimmed { first: Sequence(first) });
                }
                let entries = (first..).zip(records).filter(|(number, _)| *number >= self.next);
                let time = time(ms);
                self.entries.extend(entries.map(|(number, value)| Entry {
                    sequence: Sequence(number),
                    time,
                    value,
                }));
                self.next = number + 1;
                continue;
            }

            // Before looking, so that nothing is missed in between
            if self.is_following && self.updates.is_none() {
                let key = format!("{}{KIND}", journal.name);
                self.updates = Some(keys.sequence(&key, &journal.name).await?);
            }
            while let Some(updates) = &mut self.updates
                && let Some(Some(_)) = updates.next().now_or_never()
            {}
            let until = match self.until {
                Some(until) => until,
                None => {
                    journal.check_name()?;
                    let last = journal.nearest(u64::MAX, Nearest::AtOrBefore).await?;
                    if self.next == Sequence::END.0 {
                        self.next = last.map_or(0, |(last, _)| last + 1);
                        self.look_from = self.next;
                        if !self.is_following {
                            return Ok(None);
                        }
                    }
                    if self.next > 0
                        && let Some(last) = last
                    {
                        // One that comes now may be there twice, and the first one before this begins
                        let first = journal.nearest(self.next, Nearest::AtOrAfter).await?.unwrap_or(last);
                        let start = journal.ten_minutes_before(first).await?;
                        let (start, end) = (journal.key(start), journal.key(self.next));
                        let mut found = keys.scan(&start, &end, &journal.place()).await?;
                        while let Some(found) = found.next().await {
                            let found = found?;
                            if journal.number(&found.key).is_some() {
                                let ms = found.version.modified_ms;
                                let (_, value) = Record::read(found)?;
                                value.pieces.iter().for_each(|piece| _ = self.see(ms, piece.id));
                            }
                        }
                    }
                    let last = last.map_or(0, |(last, _)| last);
                    *self.until.insert(if self.is_following { u64::MAX - 1 } else { last })
                }
            };
            if self.look_from > until {
                return Ok(None);
            }
            let (start, end) = (journal.key(self.look_from), journal.key(until + 1));
            let mut found = keys.scan(&start, &end, &journal.place()).await?;
            while self.page.len() < PAGE
                && let Some(found) = found.next().await
            {
                let found = found?;
                if let Some(number) = journal.number(&found.key) {
                    self.look_from = number + 1;
                    self.page.push_back((number, found));
                }
            }
            if !self.page.is_empty() {
                self.look_after = LOOK_AFTER[0];
                continue;
            }
            let Some(updates) = &mut self.updates else {
                // The last one was there, so all that was left to read has been trimmed since. The
                // next one tells
                let next = journal.nearest(self.look_from, Nearest::AtOrAfter).await?;
                let Some((next, _)) = next else { return Ok(None) };
                self.until = Some(next);
                continue;
            };
            match select(updates.next(), pin!(sleep(self.look_after))).await {
                Either::Left((Some(_), _)) => self.look_after = LOOK_AFTER[0],
                Either::Left((None, look)) => {
                    look.await;
                    self.updates = None;
                }
                Either::Right(_) => self.look_after = (self.look_after * 2).min(LOOK_AFTER[1]),
            }
        }
    }

    /// Remembers a bundle, and returns whether it was there in the ten minutes before, too. This
    /// only depends on those, so that all readers show the same.
    fn see(&mut self, ms: u64, piece: Uuid) -> bool {
        while let Some((at, old)) = self.seen.pop_front_if(|(at, _)| *at + TWICE_MS < ms) {
            if self.seen_last.get(&old) == Some(&at) {
                self.seen_last.remove(&old);
            }
        }
        self.seen.push_back((ms, piece));
        self.seen_last.insert(piece, ms).is_some()
    }
}

/// Returns the records of a bundle, unless it is none.
fn records(bundle: &Bytes) -> Option<Vec<Bytes>> {
    let (head, rest) = bundle.split_first_chunk::<5>()?;
    let [FORMAT, count @ ..] = *head else { return None };
    let (table, _) = rest.split_at_checked(4 * u32::from_le_bytes(count) as usize)?;
    let mut start = head.len() + table.len();
    let record = |length: &[u8; 4]| {
        let record = start..start.checked_add(u32::from_le_bytes(*length) as usize)?;
        start = record.end;
        (start <= bundle.len()).then(|| bundle.slice(record))
    };
    let records: Vec<_> = table.as_chunks().0.iter().map(record).collect::<Option<_>>()?;
    (start == bundle.len() && !records.is_empty()).then_some(records)
}

#[cfg(test)]
#[path = "tests/journal.rs"]
mod tests;
