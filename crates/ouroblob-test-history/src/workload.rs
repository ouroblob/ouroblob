use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;

use crate::Answer;
use crate::Condition;
use crate::Event;
use crate::Request;

/// Some gateways as clients reach them, and what else the clients need.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Target {
    /// Returns a random number below `limit`.
    fn below(&self, limit: u64) -> u64;
    /// Waits.
    async fn sleep(&self, duration: Duration);
    /// Writes the [`Content`](crate::Content) of this version. Returns nothing if it was never
    /// asked to make the object, as in an upload that isn't completed.
    async fn write(&self, gateway: usize, name: &str, version: u64, condition: Condition) -> Option<Answer>;
    /// Deletes an object.
    async fn delete(&self, gateway: usize, name: &str, condition: Condition) -> Answer;
    /// Reads an object or a part of it, or only asks about it.
    async fn read(&self, gateway: usize, name: &str) -> Answer;
    /// Returns the versions of all objects whose names start with `prefix`, unless it fails.
    async fn list(&self, gateway: usize, prefix: &str) -> Option<BTreeMap<String, u64>>;
    /// Returns whether this version may be deleted at any time after it was written, as a rule of
    /// the bucket says. Nothing else may.
    fn may_expire(&self, _version: u64) -> bool {
        false
    }
}

/// How much happens in a round.
#[derive(Clone, Copy, Debug)]
pub struct Round {
    /// How many gateways there are.
    pub gateways: usize,
    /// How many clients send requests at the same time.
    pub clients: usize,
    /// How many requests each of them sends.
    pub requests: usize,
    /// How many objects they share.
    pub objects: usize,
    /// Whether an object is changed with and without conditions. If not, some are only changed
    /// with one, and the others never.
    pub is_mixed: bool,
    /// How long a client waits at most before its next request.
    pub pause: Duration,
    /// How long an object may stay unreadable once nothing fails any more.
    pub patience: Duration,
}

/// Clients that write, read, list and delete the same few objects.
#[derive(Debug)]
pub struct Workload<T> {
    target: T,
    /// What the names of all objects start with.
    prefix: String,
    start: Instant,
    now: Cell<Duration>,
    rounds: Cell<u64>,
    versions: Cell<u64>,
}

impl<T: Target> Workload<T> {
    /// Starts the clock. No other workload may use this prefix in the same bucket.
    pub fn new(target: T, prefix: &str) -> Self {
        let (now, rounds, versions) = Default::default();
        Self { target, prefix: prefix.to_owned(), start: Instant::now(), now, rounds, versions }
    }

    /// Returns what the clients talk to.
    pub fn target(&self) -> &T {
        &self.target
    }

    /// Runs the clients on new objects, and returns all that has happened to them. At the end,
    /// `calm` makes everything work again, and then each object is read through each gateway.
    ///
    /// # Panics
    ///
    /// When one can't be read then.
    pub async fn round(&self, round: Round, calm: impl Future<Output = ()>) -> Vec<Event> {
        self.rounds.update(|rounds| rounds + 1);
        let prefix = format!("{}round{}/", self.prefix, self.rounds.get());
        let names: Vec<_> = (0..round.objects).map(|index| format!("{prefix}object {index}")).collect();
        // The last version of each that somebody knows of
        let known = RefCell::new(BTreeMap::<String, u64>::new());
        let events = RefCell::new(Vec::new());
        let note = |name: &str, gateway, start, request, answer: Answer| {
            match (&request, &answer) {
                (Request::Write(version, _), Answer::Done) => {
                    known.borrow_mut().insert(name.to_owned(), *version);
                }
                (Request::Read | Request::List, Answer::Found(Some(version))) => {
                    known.borrow_mut().insert(name.to_owned(), *version);
                }
                (Request::Read | Request::List, Answer::Found(None)) | (Request::Delete(_), Answer::Done) => {
                    known.borrow_mut().remove(name);
                }
                _ => {}
            }
            let end = self.now();
            events.borrow_mut().push(Event { name: name.to_owned(), gateway, start, end, request, answer });
        };
        let list = async |gateway| {
            let start = self.now();
            let Some(mut found) = self.target.list(gateway, &prefix).await else { return false };
            // It says something about each of them
            for name in &names {
                note(name, gateway, start, Request::List, Answer::Found(found.remove(name)));
            }
            assert!(found.is_empty(), "nobody has written these: {found:?}");
            true
        };
        let read = async |gateway, name: &String| {
            let start = self.now();
            let answer = self.target.read(gateway, name).await;
            let is_known = answer != Answer::Unknown;
            note(name, gateway, start, Request::Read, answer);
            is_known
        };

        let client = async |_| {
            let mut gateway = 0;
            for request in 0..round.requests {
                self.target.sleep(round.pause.mul_f64(self.target.below(1000) as f64 / 1000.0)).await;
                if request == 0 || self.target.below(5) == 0 {
                    gateway = self.target.below(round.gateways as u64) as usize;
                }
                let index = self.target.below(names.len() as u64) as usize;
                let name = &names[index];
                let last = known.borrow().get(name).copied();
                let has_condition =
                    if round.is_mixed { self.target.below(3) > 0 } else { index.is_multiple_of(2) };
                let condition = match last {
                    _ if !has_condition => Condition::None,
                    Some(version) if self.target.below(3) > 0 => Condition::Is(version),
                    _ => Condition::Absent,
                };
                match self.target.below(20) {
                    0 => _ = list(gateway).await,
                    1..=7 => _ = read(gateway, name).await,
                    8..=10 => {
                        // Only a write can want that nothing is there. This asks for any version
                        let condition = match condition {
                            Condition::Absent => {
                                Condition::Is(1 + self.target.below(self.versions.get() + 1))
                            }
                            condition => condition,
                        };
                        let start = self.now();
                        let answer = self.target.delete(gateway, name, condition).await;
                        note(name, gateway, start, Request::Delete(condition), answer);
                    }
                    _ => {
                        self.versions.update(|versions| versions + 1);
                        let (version, start) = (self.versions.get(), self.now());
                        if let Some(answer) = self.target.write(gateway, name, version, condition).await {
                            note(name, gateway, start, Request::Write(version, condition), answer);
                            if self.target.may_expire(version) {
                                // As if somebody had asked for that, and has heard nothing
                                let delete = Request::Delete(Condition::Is(version));
                                note(name, gateway, start, delete, Answer::Unknown);
                            }
                        }
                    }
                }
            }
        };
        join_all((0..round.clients).map(client)).await;

        calm.await;
        let end = Instant::now() + round.patience;
        for gateway in 0..round.gateways {
            for name in &names {
                while !read(gateway, name).await {
                    assert!(Instant::now() < end, "{name} can't be read through gateway {gateway}");
                    self.target.sleep(Duration::from_millis(500)).await;
                }
            }
            while !list(gateway).await {
                assert!(Instant::now() < end, "gateway {gateway} can't list objects");
                self.target.sleep(Duration::from_millis(500)).await;
            }
        }
        events.into_inner()
    }

    /// Deletes the objects of a round, if it can.
    pub async fn forget(&self, events: &[Event]) {
        let names: BTreeSet<_> = events.iter().map(|event| &event.name).collect();
        for name in names {
            self.target.delete(0, name, Condition::None).await;
        }
    }

    /// Returns the time since the start, but never the same twice.
    fn now(&self) -> Duration {
        self.now.set(self.start.elapsed().max(self.now.get() + Duration::from_nanos(1)));
        self.now.get()
    }
}
