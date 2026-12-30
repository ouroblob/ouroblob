//! Tells whether what clients were told about objects can be true. Only tests may
//! depend on it.

mod check;
mod event;

pub use check::Wrong;
pub use check::check;
pub use event::Answer;
pub use event::Condition;
pub use event::Event;
pub use event::Request;
