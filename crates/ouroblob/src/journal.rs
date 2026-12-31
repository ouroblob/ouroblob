use std::cell::Cell;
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
use std::time::Instant;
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
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::ValueOwner;
use ouroblob_catalog::ValueRecord;
use ouroblob_catalog::piece_index;
use ouroblob_meta::Cluster;
use ouroblob_meta::HIDDEN;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Error;
use crate::Ouroblob;
use crate::Record;
use crate::Result;
use crate::Value;
use crate::object::time;
use crate::ouroblob::Inner;
use crate::value::Data;
use crate::write::NewPiece;
use crate::write::REPEATED_AFTER;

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
/// The attribute of an entry that says when it was sent first, by the clock of Oxia, in
/// milliseconds since 1970. All tries to write it have the same.
const FIRST_TRY: &str = "first-try";
/// The attribute of an entry that says how many records it has, for those who don't read its data.
const RECORDS: &str = "records";
/// An entry only counts if Oxia has it so soon after that. Oxia takes no condition with a sequence,
/// so a client that gets no answer can't rule out that a write comes later, or another time.
const COUNTS_MS: u64 = 5 * 60 * 1000;
/// How long a second one of the same bundle is left out. Two that count are never further apart
/// than [`COUNTS_MS`], and the rest is for clocks that jump.
const TWICE_MS: u64 = 10 * 60 * 1000;
/// So long after the first try, a bundle can't count any more, also if the clock of Oxia jumps back a
/// bit.
const SETTLED_MS: u64 = 6 * 60 * 1000;
/// How often to look whether it is there until then.
const LOOK_FOR_IT: Duration = Duration::from_secs(1);
/// So much earlier than it is counts as the first try, as clocks don't all go at the same speed.
const EARLY_MS: u64 = 10_000;
/// How often to send a bundle if no answer comes. Each time takes up to 30 seconds.
const TRIES: usize = 3;
/// How often to write it anew if the clock of Oxia says that it doesn't count.
const NEW_TRIES: usize = 3;
/// How many entries are looked up at once.
const PAGE: usize = 256;
/// How many bundles are read at the same time.
const AHEAD: usize = 4;
/// How soon to look whether there is something new, if nobody says so: at first, and at last.
/// It can get lost while the connection to Oxia is made.
const LOOK_AFTER: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(30)];

/// What a client writes to its journals.
#[derive(Default)]
pub(crate) struct Journals {
    /// By the names of the journals. Those with nothing to do have none.
    lines: RefCell<BTreeMap<Rc<str>, Line>>,
    /// What the clock of Oxia has said last, and when. It is told again with each answer, so it does
    /// no harm if this machine sleeps.
    clock: Cell<Option<(u64, Instant)>>,
}

/// What a client writes to one journal.
#[derive(Default)]
struct Line {
    waiting: VecDeque<Waiting>,
    /// Whether a task writes them.
    is_writing: bool,
    /// The first try of all that comes now is noted as no earlier than this: when a bundle that has
    /// had no answer can't count any more. So whatever counts from now on comes behind that, or
    /// that never counts, whichever clock is wrong.
    floor_ms: u64,
    doubt: Option<Doubt>,
}

/// The last bundle that has had no answer. It can still come.
#[derive(Clone, Copy)]
struct Doubt {
    piece: Uuid,
    /// The floor of before, which is enough again once it is there.
    floor_ms: u64,
}

/// A record that waits to be written.
struct Waiting {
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
/// All keys that begin with its name and `:journal-` belong to it. Whoever deletes all of them, such as
/// with [`Ouroblob::delete_range`], deletes the journal: the next record gets the number 1 again.
/// Those who read it are told by [`Error::Restarted`], unless it has as many records as before by the
/// time that they look.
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
    /// After [`Error::Unknown`], the record can still be stored for some minutes, but never twice.
    /// To keep the order, what this client appends next waits until it is there, or can't come any
    /// more. That takes about 6 minutes at most, unless the clocks of Oxia's servers differ. Another
    /// client, with a connection of its own, doesn't wait for that, and there is no order between the
    /// two.
    ///
    /// # Errors
    ///
    /// [`Error::TooLarge`], [`Error::Invalid`] for a name that can't be one, [`Error::Unknown`] if
    /// no answer came, or when it can't be stored.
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
        let mut lines = self.inner.journals.lines.borrow_mut();
        let line = lines.entry(self.name.clone()).or_default();
        line.waiting.push_back(Waiting { record, answer });
        if !std::mem::replace(&mut line.is_writing, true) {
            spawn(self.clone().write()).detach();
        }
        Append(stored)
    }

    /// Writes what waits, one bundle after the other, until there is nothing any more.
    async fn write(self) {
        loop {
            // Whoever comes meanwhile waits, too
            let is_wanted = || {
                let mut lines = self.inner.journals.lines.borrow_mut();
                let Some(line) = lines.get_mut(&self.name) else { return false };
                line.waiting.retain(|waiting| !waiting.answer.is_canceled());
                line.is_writing = !line.waiting.is_empty();
                let is_writing = line.is_writing;
                if !is_writing && line.floor_ms == 0 {
                    lines.remove(&self.name);
                }
                is_writing
            };
            if !self.settle(is_wanted).await {
                return;
            }
            let (mut table, mut records, mut answers) = (Vec::new(), Vec::new(), Vec::new());
            let mut size = 1 + 4;
            {
                let mut lines = self.inner.journals.lines.borrow_mut();
                let Some(line) = lines.get_mut(&self.name) else { return };
                let waiting = &mut line.waiting;
                while let Some(next) = waiting.front() {
                    let more = 4 + next.record.len();
                    let is_full = size + more > MAX_BUNDLE || answers.len() == MAX_RECORDS;
                    if is_full && !answers.is_empty() {
                        break;
                    }
                    let Some(Waiting { record, answer }) = waiting.pop_front() else { break };
                    size += more;
                    table.put_u32_le(u32::try_from(record.len()).expect("it is at most 8 MiB"));
                    records.push(record);
                    answers.push(answer);
                }
            }
            let mut bundle = BytesMut::with_capacity(size);
            bundle.put_u8(FORMAT);
            bundle.put_u32_le(u32::try_from(answers.len()).expect("there are at most 65536"));
            bundle.put_slice(&table);
            records.drain(..).for_each(|record| bundle.put_slice(&record));
            // The number of the entry is that of its last record
            let count = answers.len() as u64;
            let error = match self.bundle_write(bundle.freeze(), &answers).await {
                Ok(None) => continue,
                Ok(Some(last)) => {
                    for (number, answer) in (last + 1 - count..).zip(answers) {
                        _ = answer.send(Ok(Sequence(number)));
                    }
                    continue;
                }
                Err(error) => error,
            };
            // Or they could be stored without what comes before them
            let mut behind = VecDeque::new();
            {
                let mut lines = self.inner.journals.lines.borrow_mut();
                if let Some(line) = lines.get_mut(&self.name) {
                    behind = std::mem::take(&mut line.waiting);
                    line.is_writing = false;
                    if line.floor_ms == 0 {
                        lines.remove(&self.name);
                    }
                }
            }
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

    /// Waits until a bundle can count that comes behind all others, or returns false once nobody
    /// wants that any more.
    async fn settle(&self, is_wanted: impl Fn() -> bool) -> bool {
        let Journals { lines, .. } = &self.inner.journals;
        loop {
            let line = lines.borrow().get(&self.name).map(|line| (line.floor_ms, line.doubt));
            let Some((floor_ms, doubt)) = line else { return is_wanted() };
            // If the clock is wrong, it only comes too early or too late
            if floor_ms == 0 || self.now_ms().is_none_or(|now_ms| now_ms >= floor_ms) {
                return is_wanted();
            }
            if let Some(doubt) = doubt
                && let Ok(found) = self.inner.piece_keys(Some(&self.name), doubt.piece).await
                && found.iter().any(does_count)
            {
                if let Some(line) = lines.borrow_mut().get_mut(&self.name) {
                    (line.floor_ms, line.doubt) = (doubt.floor_ms, None);
                }
                continue;
            }
            if !is_wanted() {
                return false;
            }
            sleep(LOOK_FOR_IT).await;
        }
    }

    /// Returns what the clock of Oxia is likely to say, or a bit less, if it has ever said
    /// something. This stands still while the machine sleeps, and doesn't jump if somebody sets its
    /// clock: what is too early costs another try, and what is too late a long wait.
    fn now_ms(&self) -> Option<u64> {
        let (said_ms, at) = self.inner.journals.clock.get()?;
        Some((said_ms + at.elapsed().as_millis() as u64).saturating_sub(EARLY_MS))
    }

    /// Writes a bundle with a record for each of the `answers`, and returns the number of the last
    /// one.
    /// Nothing if nobody waits for them any more.
    async fn bundle_write(
        &self,
        bundle: Bytes,
        answers: &[oneshot::Sender<Result<Sequence>>],
    ) -> Result<Option<u64>> {
        let count = answers.len() as u64;
        let (inner, clock) = (&self.inner, &self.inner.journals.clock);
        let key = format!("{}{KIND}", self.name);
        let mut wrong = String::new();
        for _ in 0..NEW_TRIES {
            // The last answer may have shown that it is too early
            if !self.settle(|| answers.iter().any(|answer| !answer.is_canceled())).await {
                return Ok(None);
            }
            let id = Uuid::new_v4();
            let (namespace, pieces) = (inner.namespace, vec![id]);
            let partition = Some(&*self.name);
            let owner = ValueOwner { namespace, pieces, partition, key: &key, is_numbered: true };
            let owner = ChunkOwner::value(&owner)?;
            let written = inner.piece_write(&owner, id, Value(Data::Whole(bundle.clone()))).await?;
            let NewPiece { piece, started, late_owner, late } = written;
            // The data can take long, so this is asked only now
            if clock.get().is_none() {
                clock.set(Some((inner.meta.store_time().await?, Instant::now())));
            }
            let since = Instant::now();
            let floor_ms = inner.journals.lines.borrow().get(&self.name).map_or(0, |line| line.floor_ms);
            let first_ms = self.now_ms().unwrap_or_default().max(floor_ms);
            let indexes = vec![piece_index(id)];
            let attributes = [(FIRST_TRY, first_ms), (RECORDS, count)]
                .map(|(name, value)| (name.to_owned(), value.to_string()))
                .into();
            let partition = Some(self.name.to_string());
            let record = ValueRecord {
                write: id,
                replaced: Vec::new(),
                attributes,
                pieces: vec![piece],
                indexes: indexes.clone(),
                partition: partition.clone(),
            };
            let put = KeyPut {
                key: key.clone(),
                value: record.encode(&[]).into(),
                partition,
                steps: vec![count],
                indexes,
                ..KeyPut::default()
            };

            let mut failure = "it took too long to store the data".to_owned();
            let (mut is_sent, mut last) = (false, None);
            for _ in 0..TRIES {
                // Later than that, it can't count, or its data may be deleted
                if started.elapsed() >= MAX_WRITE_TIME || since.elapsed() >= Duration::from_millis(COUNTS_MS)
                {
                    break;
                }
                let asked = Stopwatch::start();
                let done = inner.keys.put(put.clone()).await;
                let was_only_once =
                    !std::mem::replace(&mut is_sent, true) && asked.elapsed() < REPEATED_AFTER;
                match done {
                    Ok(Some((key, version))) => {
                        clock.set(Some((version.modified_ms, Instant::now())));
                        let number = self.number(&key).filter(|number| *number >= count);
                        let does_count = is_in_time(first_ms, version.modified_ms);
                        // The client of Oxia can also have sent it twice at once, if another server
                        // leads now. Then it is there twice, or one can still come
                        let was_only_once = was_only_once
                            && (does_count
                                || inner
                                    .piece_keys(Some(&self.name), id)
                                    .await
                                    .is_ok_and(|found| found.len() == 1));
                        if was_only_once && !does_count {
                            // It never will, and no other one can come. So it is as if it weren't there
                            wrong = format!(
                                "the clock of Oxia has jumped: it says {} ms, and the bundle was sent after {first_ms} ms",
                                version.modified_ms
                            );
                            is_sent = false;
                            break;
                        }
                        last = number.filter(|_| does_count);
                        if was_only_once {
                            break;
                        }
                        failure = "it came too late".to_owned();
                    }
                    Ok(None) => failure = "Oxia has asked for a condition".to_owned(),
                    Err(error) => failure = error.to_string(),
                }
                // Readers show the first one that counts
                match inner.piece_keys(Some(&self.name), id).await {
                    Ok(found) => {
                        let mut found = found.into_iter().filter(does_count);
                        last = found.find_map(|found| self.number(&found.key)).or(last);
                    }
                    // The answer can be that of another one than the first
                    Err(error) => (last, failure) = (None, error.to_string()),
                }
                if last.is_some() {
                    break;
                }
            }
            if let Some(last) = last {
                inner.client.add_late(late_owner, late).await;
                return Ok(Some(last));
            }
            if is_sent {
                if let Some(line) = inner.journals.lines.borrow_mut().get_mut(&self.name) {
                    line.doubt = Some(Doubt { piece: id, floor_ms });
                    line.floor_ms = first_ms + SETTLED_MS;
                }
                return Err(Error::Unknown(failure));
            }
            if wrong.is_empty() {
                return Err(Error::Unavailable(failure));
            }
        }
        Err(Error::Unavailable(wrong))
    }

    /// Reads the records from this number on, or from the next one that there is, up to the last one
    /// that is there when this begins.
    ///
    /// Yields [`Error::Trimmed`] if some of them are gone, unless it begins with
    /// [`Sequence::START`], and [`Error::Lost`] if the data of one can't be found although it wasn't
    /// trimmed. Both say where to go on. [`Error::Restarted`] means to begin with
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
            has_waited: false,
            look_after: LOOK_AFTER[0],
        };
        Entries(
            stream::try_unfold(reader, async |mut reader| {
                Ok(reader.next().await?.map(|entry| (entry, reader)))
            })
            .boxed_local(),
        )
    }

    /// Frees the records before this one. Some of them can stay: those that were stored together with
    /// others, those of the last ten minutes before the last record, and that itself.
    ///
    /// # Errors
    ///
    /// When Oxia fails. Doing it again does no harm.
    pub async fn trim(&self, before: Sequence) -> Result<()> {
        self.check_name()?;
        // Without the last one, the numbers would begin anew
        let Some(last) = self.nearest(u64::MAX, Nearest::AtOrBefore).await? else { return Ok(()) };
        // Whatever is deleted must not come again: readers know a second one of a bundle only by the
        // first one. What is older than this has no second one that still comes and counts
        let mut end = self.ten_minutes_before(last).await?;
        if let Some((first, _)) = self.nearest(before.0, Nearest::AtOrAfter).await? {
            end = end.min(first);
        }
        // If a second one is there already, its first one stays, too
        while let Some((number, ms)) = self.nearest(end, Nearest::AtOrAfter).await? {
            let start = self.key(self.ten_minutes_before((number, ms)).await?);
            let mut found = self.inner.keys.scan(&start, &self.key(u64::MAX), &self.place()).await?;
            let (mut deleted, mut first) = (HashMap::new(), end);
            while let Some(found) = found.next().await {
                let found = found?;
                let Some(number) = self.number(&found.key) else { continue };
                if found.version.modified_ms > ms + TWICE_MS {
                    break;
                }
                if !does_count(&found) {
                    continue;
                }
                for piece in Record::read(found)?.1.pieces {
                    if number < end {
                        deleted.entry(piece.id).or_insert(number);
                    } else if let Some(number) = deleted.get(&piece.id) {
                        first = first.min(*number);
                    }
                }
            }
            if first == end {
                break;
            }
            end = first;
        }
        let trimmed = self.inner.keys.delete_range(&self.key(0), &self.key(end), Some(&self.name)).await;
        trimmed.map_err(Error::of_write)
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
    /// Whether it has waited for more since it has found something.
    has_waited: bool,
    look_after: Duration,
}

/// An entry that was read.
struct Read {
    /// The number of its last record.
    number: u64,
    /// That of its first one, unless somebody else has made this entry.
    first: Option<u64>,
    ms: u64,
    /// Its piece, and what that has, or nothing if the entry doesn't count.
    piece: Option<(Uuid, Result<Bytes>)>,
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
                    let (ms, does_count) = (found.version.modified_ms, does_count(&found));
                    let (record, value) = Record::read(found)?;
                    let count = value.attributes.get(RECORDS).and_then(|count| count.parse().ok());
                    let first = count.and_then(|count| (number + 1).checked_sub(count));
                    // Its data may be deleted already
                    let id = value.pieces.first().map(|piece| piece.id).filter(|_| does_count);
                    let piece = match id {
                        Some(id) => Some((id, inner.value_read(value, 0..record.size).bytes().await)),
                        None => None,
                    };
                    Ok(Read { number, first, ms, piece })
                };
                self.reads.push_back(read.boxed_local());
            }
            if let Some(read) = self.reads.next().await {
                let Read { number, first, ms, piece } = read?;
                if let Some(first) = first
                    && self.next > 0
                    && first > self.next
                {
                    return Err(Error::Trimmed { first: Sequence(first) });
                }
                let Some((piece, bundle)) = piece else {
                    self.next = number + 1;
                    continue;
                };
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
                let bundle = match bundle {
                    Err(Error::Gone) => return Err(Error::Lost { next: Sequence(number + 1) }),
                    bundle => bundle?,
                };
                let records = records(&bundle);
                let first =
                    first.zip(records).filter(|(first, records)| first + records.len() as u64 == number + 1);
                let Some((first, records)) = first else {
                    let key = journal.key(number);
                    let reason = format!("{key:?} is no entry of a journal");
                    return Err(Error::Unreadable { key: Some(key), reason });
                };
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
                    if self.next > last.map_or(1, |(last, _)| last + 1) {
                        return Err(Error::Restarted);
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
                            if journal.number(&found.key).is_some() && does_count(&found) {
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
                self.has_waited = false;
                self.look_after = LOOK_AFTER[0];
                continue;
            }
            let Some(updates) = &mut self.updates else {
                // The last one was there, so all that was left to read has been trimmed since. The
                // next one tells
                let next = journal.nearest(self.look_from, Nearest::AtOrAfter).await?;
                let Some((next, _)) = next else {
                    return if self.next > 0 { Err(Error::Restarted) } else { Ok(None) };
                };
                self.until = Some(next);
                continue;
            };
            if std::mem::replace(&mut self.has_waited, true) && self.next > 1 {
                // The last entry always stays, unless somebody deletes the journal
                let last = journal.nearest(u64::MAX, Nearest::AtOrBefore).await?;
                if last.is_none_or(|(last, _)| last + 1 < self.next) {
                    return Err(Error::Restarted);
                }
            }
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

/// Whether Oxia has had an entry soon enough after its first try. All see the same: Oxia notes its
/// time together with the number.
fn does_count(found: &KeyRecord) -> bool {
    let value = ValueRecord::decode(&found.key, &found.value).ok();
    let first_ms = value.and_then(|value| value.attributes.get(FIRST_TRY)?.parse().ok());
    // Another version may count in another way, but then it can't be read here either
    first_ms.is_some_and(|first_ms| is_in_time(first_ms, found.version.modified_ms))
}

fn is_in_time(first_ms: u64, stored_ms: u64) -> bool {
    stored_ms.checked_sub(first_ms).is_some_and(|after| after <= COUNTS_MS)
}

/// Returns the records of a bundle, unless it is none.
pub(crate) fn records(bundle: &Bytes) -> Option<Vec<Bytes>> {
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
