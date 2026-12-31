use std::fmt;
use std::time::Duration;

/// A request about one object, and what its client was told.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    /// The name of the object.
    pub name: String,
    /// The number of the gateway that was asked.
    pub gateway: usize,
    /// When it was sent, since the start of the test. No two times are the same.
    pub start: Duration,
    /// When the answer was there, or the client gave up.
    pub end: Duration,
    /// What the client asked for.
    pub request: Request,
    /// What it was told.
    pub answer: Answer,
}

/// What a client asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// To read the object, or to hear about it.
    Read,
    /// To list it with others.
    List,
    /// To write this version of the object. No two writes have the same.
    Write(u64, Condition),
    /// To delete the object.
    Delete(Condition),
}

/// What must be true of the object that is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// Nothing.
    None,
    /// There is none.
    Absent,
    /// There is one.
    Present,
    /// It is this version.
    Is(u64),
}

/// What a client hears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It is written or deleted.
    Done,
    /// The condition isn't true, and nothing was done.
    Refused,
    /// Like `Refused`, as this version was there, or none.
    RefusedFor(Option<u64>),
    /// All of the object was this version, or there was none.
    Found(Option<u64>),
    /// The object had something that nobody has written, such as parts of two versions.
    Damaged(String),
    /// Nothing, or that something has failed. It may be done, also later.
    Unknown,
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { gateway, start, end, request, answer, .. } = self;
        write!(f, "{start:>14.6?} to {end:>14.6?}, gateway {gateway}: {request:?}: {answer:?}")
    }
}
