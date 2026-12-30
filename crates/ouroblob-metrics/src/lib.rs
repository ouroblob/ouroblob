//! What the programs of ouroblob count, and how Prometheus gets it.
//!
//! What is counted is in statics, which all threads add to. They are written to a [`Page`]
//! when somebody asks for it.

#[cfg(not(compio_sim))]
mod listener;
mod page;

#[cfg(not(compio_sim))]
pub use listener::Listener;
pub use page::Calls;
pub use page::Counter;
pub use page::Histogram;
pub use page::Page;
pub use page::Verdict;
