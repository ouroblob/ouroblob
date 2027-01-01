//! Stores values of any size under keys, with conditions, lists, watchers and journals.
//!
//! ```no_run
//! use ouroblob::Ouroblob;
//!
//! # async fn example() -> ouroblob::Result<()> {
//! let ouroblob = Ouroblob::connect("oxia:6648").await?;
//! ouroblob.put("greetings/en", "hello").attribute("language", "English").await?;
//! if let Some(found) = ouroblob.get("greetings/en").await? {
//!     println!("{:?}", found.value.bytes().await?);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! It runs on [compio](https://docs.rs/compio). [The guide](https://github.com/ouroblob/ouroblob/blob/main/skills/key-value/SKILL.md)
//! says how to set it up, what each error means, and what the order of the keys is.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod archives;
mod buffer_budget;
#[cfg(not(any(test, compio_sim)))]
mod builder;
mod chunk_writer;
mod client;
#[cfg(not(compio_sim))]
mod connect;
mod copies;
mod delete;
mod door;
mod error;
mod exchange;
mod failure;
mod find;
mod groups;
mod journal;
pub mod kinds;
mod list;
mod nodes;
mod object;
mod object_reader;
mod object_writer;
#[doc(hidden)]
pub mod objects;
mod ouroblob;
mod put;
mod record;
mod restores;
mod update;
mod value;
mod watch;
mod write;

#[cfg(not(any(test, compio_sim)))]
pub use builder::Builder;
pub use delete::Delete;
pub use delete::DeleteRange;
pub use failure::Error;
pub use failure::Result;
pub use find::Find;
pub use find::Get;
pub use find::Head;
pub use groups::Grouped;
pub use groups::Groups;
pub use journal::Append;
pub use journal::Entries;
pub use journal::Entry;
pub use journal::Journal;
pub use journal::Sequence;
pub use list::List;
pub use list::Scan;
pub use list::Walk;
pub use ouroblob::Ouroblob;
pub use put::Put;
pub use record::Attributes;
pub use record::GetResult;
pub use record::PutResult;
pub use record::Record;
pub use record::Version;
pub use update::Update;
pub use value::IntoValue;
pub use value::Value;
pub use value::ValueStream;
pub use watch::Event;
pub use watch::Events;
pub use watch::Watch;

/// The examples of the guide, which are compiled with the tests of the documentation.
#[cfg(doctest)]
#[doc = include_str!("../../../skills/key-value/SKILL.md")]
struct Guide;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/random.rs"]
mod random;
