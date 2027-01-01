//! Many small requests to a node in one stream.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fmt;
use std::mem::take;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::rc::Weak;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::Stream;
use futures_util::task::AtomicWaker;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::Cancel;
use ouroblob_proto::FIRST_LIMITS;
use ouroblob_proto::Limits;
use ouroblob_proto::MAX_BATCH;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::Request;
use ouroblob_proto::Requests;
use ouroblob_proto::Responses;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::request::Kind;
use ouroblob_proto::response::Result as Outcome;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

/// For how long a stream gets new requests. Nodes end connections after about an hour.
const MAX_AGE: Duration = Duration::from_secs(50 * 60);
/// A node answers at once when a request is cancelled, whatever its disks do. If somebody has given
/// up a request and nothing at all has come from the node for so long since then, the stream is
/// dead.
const SILENT: Duration = Duration::from_secs(5);
/// How often to look for that.
const LOOK_EVERY: Duration = Duration::from_secs(1);
/// How long to believe that a node doesn't know such streams. It may be a newer one after that.
const UNKNOWN_FOR: Duration = Duration::from_secs(60);
/// How long a write waits for its turn at most.
pub(crate) const MAX_TURN: Duration = Duration::from_secs(30);
/// About what a request has besides its data.
const OVERHEAD: u64 = 64;

/// Small requests to one node. Clones share the stream. It connects with the first request, on a
/// connection of its own.
#[derive(Clone, Debug)]
pub(crate) struct Exchange(Rc<Inner>);

/// Tells a write that waits for its turn from one whose disk hangs. A node takes them about in the
/// order they were sent.
#[derive(Clone, Debug)]
pub(crate) struct Turn {
    exchange: Exchange,
    since: Instant,
    /// After so many writes, all that were sent before it would be done.
    end: u64,
}

impl Turn {
    /// Whether the node is still busy with others before it, and has written one in the time of
    /// `within`.
    pub(crate) fn is_waiting(&self, within: Duration) -> bool {
        let Inner { written, last_written, .. } = &*self.exchange.0;
        written.get() < self.end
            && last_written.get().is_some_and(|last| last.elapsed() < within)
            && self.since.elapsed() < MAX_TURN
    }
}

/// Why a request has no result.
#[derive(Debug)]
pub(crate) enum Failed {
    /// The node doesn't know such streams. Nothing was done.
    Unknown,
    /// The answer to this one request.
    Refused(Status),
    /// The stream has broken, and nobody knows whether this was done.
    Broken(Status),
}

struct Inner {
    connect: Box<dyn Fn() -> Option<Channel>>,
    broken: Box<dyn Fn(&Status)>,
    /// The writes that weren't sent yet, and the reads. Neither waits for the other.
    waiting: [RefCell<VecDeque<Job>>; 2],
    /// The stream that gets them. Older ones only finish what they have.
    line: RefCell<Option<Rc<Line>>>,
    /// When the node has said that it doesn't know such streams.
    unknown: Cell<Option<Instant>>,
    /// How much it has written, and when it did last.
    written: Cell<u64>,
    last_written: Cell<Option<Instant>>,
    /// Whether it isn't used at all.
    is_off: Cell<bool>,
}

/// A stream to the node.
#[derive(Debug)]
struct Line {
    exchange: Weak<Inner>,
    opened: Instant,
    limits: Cell<Limits>,
    /// The id of the last request.
    last: Cell<u64>,
    /// The requests that were sent and have no answer.
    open: RefCell<BTreeMap<u64, Sent>>,
    /// How many of them are writes and how many are reads, and their bytes.
    counts: [Cell<u32>; 2],
    bytes: [Cell<u64>; 2],
    /// Those of them that nobody waits for any more, until the node is told.
    cancelled: RefCell<Vec<u64>>,
    /// Whether the node has accepted the stream.
    is_accepted: Cell<bool>,
    /// When somebody has given up a request, if nothing has come from the node since then.
    quiet_since: Cell<Option<Instant>>,
    /// Wakes the side that sends.
    waker: AtomicWaker,
}

type Answer = oneshot::Sender<Result<Outcome, Failed>>;
/// Where a request was sent, once it was.
type Place = Rc<RefCell<Option<(Weak<Line>, u64)>>>;

#[derive(Debug)]
struct Job {
    kind: Kind,
    /// What it counts for the limits.
    bytes: u64,
    answer: Answer,
    place: Place,
}

#[derive(Debug)]
struct Sent {
    /// 0 for a write, and 1 for a read.
    lane: usize,
    bytes: u64,
    answer: Answer,
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Exchange").field("line", &self.line).finish_non_exhaustive()
    }
}

impl Exchange {
    /// `connect` makes a new channel each time. `broken` is told once each time that a stream
    /// breaks on which somebody has waited, however many requests that were.
    pub(crate) fn new(
        connect: impl Fn() -> Option<Channel> + 'static,
        broken: impl Fn(&Status) + 'static,
    ) -> Self {
        Self(Rc::new(Inner {
            connect: Box::new(connect),
            broken: Box::new(broken),
            waiting: Default::default(),
            line: RefCell::default(),
            unknown: Cell::default(),
            written: Cell::default(),
            last_written: Cell::default(),
            is_off: Cell::default(),
        }))
    }

    /// Writes a chunk of up to [`MAX_SMALL`](ouroblob_proto::MAX_SMALL). Dropping the future cancels
    /// it, and nobody knows then whether it is written.
    pub(crate) async fn write(&self, chunk: WriteRequest) -> Result<Offset, Failed> {
        let bytes = (chunk.data.len() + chunk.owner.len()) as u64;
        match self.ask(Kind::Write(chunk), bytes).await? {
            Outcome::Written(offset) => {
                self.0.written.update(|written| written + 1);
                self.0.last_written.set(Some(Instant::now()));
                Ok(Offset {
                    shelf: ShelfId::new(offset.shelf),
                    volume: VolumeId::new(offset.volume),
                    position: offset.position,
                })
            }
            _ => Err(Failed::Refused(Status::internal("the node has answered something else"))),
        }
    }

    /// Reads `read.length` bytes, which must be from 1 to
    /// [`MAX_SMALL`](ouroblob_proto::MAX_SMALL), and checks their CRC. Dropping the future cancels
    /// it.
    pub(crate) async fn read(&self, read: ReadRequest) -> Result<Bytes, Failed> {
        let length = read.length;
        match self.ask(Kind::Read(read), length).await? {
            Outcome::Read(found)
                if found.data.len() as u64 != length || crc32c(&found.data) != found.crc32c =>
            {
                Err(Failed::Refused(Status::data_loss("the data was damaged on its way")))
            }
            Outcome::Read(found) => Ok(found.data),
            _ => Err(Failed::Refused(Status::internal("the node has answered something else"))),
        }
    }

    /// Whether the node has said that it doesn't know such streams, not long ago.
    pub(crate) fn is_unknown(&self) -> bool {
        self.0.is_off.get() || self.0.unknown.get().is_some_and(|since| since.elapsed() < UNKNOWN_FOR)
    }

    /// Lets it be as if the node didn't know such streams.
    pub(crate) fn turn_off(&self) {
        self.0.is_off.set(true);
    }

    /// Returns when it is the turn of a write that is about to be sent.
    pub(crate) fn turn(&self) -> Turn {
        let sent = self.0.line.borrow().as_ref().map_or(0, |line| line.counts[0].get());
        let ahead = self.0.waiting[0].borrow().len() as u64 + u64::from(sent);
        Turn { exchange: self.clone(), since: Instant::now(), end: self.0.written.get() + ahead }
    }

    async fn ask(&self, kind: Kind, bytes: u64) -> Result<Outcome, Failed> {
        if self.is_unknown() {
            return Err(Failed::Unknown);
        }
        let (answer, answered) = oneshot::channel();
        let place = Place::default();
        let lane = usize::from(matches!(kind, Kind::Read(_)));
        self.0.waiting[lane].borrow_mut().push_back(Job { kind, bytes, answer, place: place.clone() });
        let mut asked = Asked { exchange: &self.0, place, is_answered: false };
        self.0.send();
        let answer = answered.await;
        asked.is_answered = true;
        answer.unwrap_or_else(|_| Err(Failed::Broken(Status::unavailable("the client stops"))))
    }
}

/// Cancels a request if it is dropped before the answer.
struct Asked<'a> {
    exchange: &'a Inner,
    place: Place,
    is_answered: bool,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if self.is_answered {
            return;
        }
        if let Some((line, id)) = self.place.take() {
            if let Some(line) = line.upgrade()
                && line.open.borrow().contains_key(&id)
            {
                line.cancelled.borrow_mut().push(id);
                line.give_up();
                line.waker.wake();
            }
            return;
        }
        let gone = self.exchange.waiting.iter().find_map(|waiting| {
            let mut waiting = waiting.borrow_mut();
            let index = waiting.iter().position(|job| Rc::ptr_eq(&job.place, &self.place))?;
            waiting.remove(index)
        });
        // One that waits for its turn says nothing about the node, but one for which there is no
        // stream yet does
        if gone.is_some()
            && let Some(line) = &*self.exchange.line.borrow()
            && !line.is_accepted.get()
        {
            line.give_up();
        }
    }
}

impl Inner {
    /// Lets the stream take what waits. Opens one if there is none, or if that is old.
    fn send(self: &Rc<Self>) {
        let line = self.line.borrow().clone();
        match line {
            Some(line) if line.opened.elapsed() < MAX_AGE => line.waker.wake(),
            _ => self.open(),
        }
    }

    /// Opens a stream that takes the place of the one that there is.
    fn open(self: &Rc<Self>) {
        let line = Rc::new(Line {
            exchange: Rc::downgrade(self),
            opened: Instant::now(),
            limits: Cell::new(FIRST_LIMITS),
            last: Cell::default(),
            open: RefCell::default(),
            counts: Default::default(),
            bytes: Default::default(),
            cancelled: RefCell::default(),
            is_accepted: Cell::default(),
            quiet_since: Cell::default(),
            waker: AtomicWaker::new(),
        });
        let old = self.line.replace(Some(line.clone()));
        // It ends once it has all its answers
        old.iter().for_each(|old| old.waker.wake());
        let channel = (self.connect)();
        // It goes on when this is dropped, for those that are still open
        compio::runtime::spawn(line.run(channel)).detach();
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.line.take().iter().for_each(|line| line.waker.wake());
    }
}

impl Line {
    fn give_up(&self) {
        self.quiet_since.set(self.quiet_since.get().or_else(|| Some(Instant::now())));
    }

    /// Whether it gets the requests that wait.
    fn is_current(&self, exchange: &Inner) -> bool {
        exchange.line.borrow().as_ref().is_some_and(|line| std::ptr::eq(&**line, self))
    }

    /// Works until the stream ends, and tells all who wait for it if that is too early.
    async fn run(self: Rc<Self>, channel: Option<Channel>) {
        let work = async {
            let channel = channel.ok_or_else(|| Status::unavailable("the node has no valid address"))?;
            let client = OuroblobClient::new(channel).max_decoding_message_size(MAX_MESSAGE);
            let mut answers = client.exchange(Sender(self.clone())).await?.into_inner();
            self.is_accepted.set(true);
            self.quiet_since.set(None);
            while let Some(message) = answers.message().await? {
                self.quiet_since.set(None);
                self.take(message)?;
            }
            Ok(())
        };
        let watch = async {
            loop {
                sleep(LOOK_EVERY).await;
                if self.quiet_since.get().is_some_and(|since| since.elapsed() >= SILENT) {
                    return Err(Status::deadline_exceeded("the node doesn't answer"));
                }
            }
        };
        let (Either::Left((ended, _)) | Either::Right((ended, _))) = select(pin!(work), pin!(watch)).await;

        // Nobody else gets it now
        let exchange = self.exchange.upgrade().filter(|exchange| self.is_current(exchange));
        let waiting = exchange.as_ref().map(|exchange| {
            exchange.line.take();
            exchange.waiting.each_ref().map(RefCell::take)
        });
        let waiting = waiting.into_iter().flatten().flatten().map(|job| job.answer);
        let answers: Vec<_> = self.open.take().into_values().map(|sent| sent.answer).chain(waiting).collect();
        let status = ended.err().unwrap_or_else(|| Status::unavailable("the node has ended the stream"));
        if status.code() == Code::Unimplemented && !self.is_accepted.get() {
            exchange.iter().for_each(|exchange| exchange.unknown.set(Some(Instant::now())));
            answers.into_iter().for_each(|answer| _ = answer.send(Err(Failed::Unknown)));
        } else if answers.iter().any(|answer| !answer.is_canceled()) || self.quiet_since.get().is_some() {
            self.exchange.upgrade().iter().for_each(|exchange| (exchange.broken)(&status));
            answers.into_iter().for_each(|answer| _ = answer.send(Err(Failed::Broken(status.clone()))));
        }
    }

    /// Hands on the answers of the node. An error is that of the stream.
    fn take(&self, message: Responses) -> Result<(), Status> {
        let Responses { responses, limits, closing } = message;
        if let Some(limits) = limits {
            self.limits.set(limits);
        }
        for response in responses {
            let sent = self.open.borrow_mut().remove(&response.id);
            let Some(Sent { lane, bytes, answer }) = sent else {
                return Err(Status::internal("the node has answered what nobody asked"));
            };
            self.counts[lane].update(|open| open - 1);
            self.bytes[lane].update(|open| open - bytes);
            let result = match response.result {
                Some(Outcome::Failure(failure)) => {
                    let code = i32::try_from(failure.code).map_or(Code::Unknown, Code::from);
                    Err(Failed::Refused(Status::new(code, failure.message)))
                }
                Some(outcome) => Ok(outcome),
                None => Err(Failed::Refused(Status::internal("the answer is empty"))),
            };
            // Nobody may wait for it any more
            _ = answer.send(result);
        }
        if closing
            && let Some(exchange) = self.exchange.upgrade()
            && self.is_current(&exchange)
        {
            exchange.line.take();
            if exchange.waiting.iter().any(|waiting| !waiting.borrow().is_empty()) {
                exchange.open();
            }
        }
        // There is room for more, or it is the end
        self.waker.wake();
        Ok(())
    }
}

/// The requests of a stream, as many at once as wait when it can send.
struct Sender(Rc<Line>);

impl Stream for Sender {
    type Item = Requests;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Requests>> {
        let line = &self.0;
        line.waker.register(context.waker());
        let mut open = line.open.borrow_mut();
        let cancelled = take(&mut *line.cancelled.borrow_mut()).into_iter();
        // Those that have their answer by now need nothing more
        let cancelled = cancelled.filter(|id| open.contains_key(id));
        let mut requests: Vec<_> =
            cancelled.map(|id| Request { id, kind: Some(Kind::Cancel(Cancel {})) }).collect();

        let exchange = line.exchange.upgrade().filter(|exchange| line.is_current(exchange));
        if let Some(exchange) = &exchange {
            let (limits, mut size) = (line.limits.get(), 0);
            // Reads first: they take no room here
            for lane in [1, 0] {
                let (count, bytes) = (&line.counts[lane], &line.bytes[lane]);
                let mut waiting = exchange.waiting[lane].borrow_mut();
                while size < MAX_BATCH as u64
                    && let Some(job) = waiting.pop_front_if(|job| {
                        // A single one always goes
                        count.get() == 0
                            || count.get() < limits.requests && bytes.get() + job.bytes <= limits.bytes
                    })
                {
                    size += OVERHEAD + if lane == 0 { job.bytes } else { 0 };
                    let Job { kind, bytes: more, answer, place } = job;
                    let id = line.last.get() + 1;
                    line.last.set(id);
                    count.update(|open| open + 1);
                    bytes.update(|open| open + more);
                    place.replace(Some((Rc::downgrade(line), id)));
                    open.insert(id, Sent { lane, bytes: more, answer });
                    requests.push(Request { id, kind: Some(kind) });
                }
            }
        }
        if !requests.is_empty() {
            return Poll::Ready(Some(Requests { requests }));
        }
        let is_over = exchange.is_none() && open.is_empty();
        if is_over { Poll::Ready(None) } else { Poll::Pending }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/exchange.rs"]
mod tests;
