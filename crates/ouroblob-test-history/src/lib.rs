//! Tells whether what clients were told about objects can be true. Only tests may
//! depend on it.

mod check;
mod content;
mod event;
mod workload;

pub use check::Wrong;
pub use check::check;
pub use check::check_but_repeats;
pub use content::Content;
pub use event::Answer;
pub use event::Condition;
pub use event::Event;
pub use event::Request;
pub use workload::Round;
pub use workload::Target;
pub use workload::Workload;
