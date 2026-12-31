use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use compio::runtime::spawn;
use futures_channel::oneshot;
use futures_util::FutureExt;
use ouroblob_meta::HIDDEN;

use crate::Error;
use crate::Ouroblob;
use crate::Result;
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

    /// Whether a journal can have this name.
    fn check_name(&self) -> Result<()> {
        // Its entries would be among those of another one
        let is_inside = self.name.contains(&format!("{KIND}-"));
        if self.name.is_empty() || self.name.starts_with(HIDDEN) || is_inside {
            return Err(Error::Invalid(format!("a journal can't have the name {:?}", self.name)));
        }
        Ok(())
    }

    /// Returns the number of the last record of an entry, if the key is one of this journal.
    fn number(&self, key: &str) -> Option<u64> {
        let number = key.strip_prefix(&*self.name)?.strip_prefix(KIND)?.strip_prefix('-')?;
        let is_number = number.len() == 20 && number.bytes().all(|byte| byte.is_ascii_digit());
        // The highest one is no number of a record, but the end
        number.parse().ok().filter(|number| is_number && *number < u64::MAX)
    }
}
