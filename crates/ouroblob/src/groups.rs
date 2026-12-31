use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::after;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::Keys;

use crate::Error;
use crate::Result;
use crate::Walk;
use crate::list::Found;

/// A key by itself, or many that start alike.
#[derive(Debug)]
pub enum Grouped<T> {
    /// What [`List`](crate::List) or [`Scan`](crate::Scan) returns for a key without the separator.
    One(T),
    /// What the keys of a group start with, up to and with the separator.
    Group(String),
}

/// Goes through a range of keys and jumps over each group, as a stream: see
/// [`Walk::group_by`]. Nothing happens before it is polled.
#[must_use = "nothing happens before it is polled"]
pub struct Groups<T>(LocalBoxStream<'static, Result<Grouped<T>>>);

impl<T> fmt::Debug for Groups<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Groups")
    }
}

impl<T> Stream for Groups<T> {
    type Item = Result<Grouped<T>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

/// Where a [`Groups`] is.
struct State<T> {
    /// All that is left, also what is in the group that was returned last.
    walk: Walk<T>,
    /// The next one after that group, if there was one.
    jump: Option<String>,
    left: usize,
}

impl<T: Found> Walk<T> {
    /// Returns all keys of a group as one, such as a folder. A group is what is the same up to the
    /// next separator, after what all keys of the range have in common: with `/`, the keys from `a/`
    /// to before `a0` are in groups such as `a/b/`. The limit counts groups and keys alike.
    ///
    /// It needs a namespace with its keys in the order of their bytes (`keySorting: natural`).
    /// Otherwise it fails with [`Error::NotSupported`], and so it does by an index.
    pub fn group_by(self, separator: impl Into<String>) -> Groups<T> {
        let separator = separator.into();
        let problem = if separator.is_empty() {
            Some(Error::Invalid("the separator is empty".to_owned()))
        } else if self.place.index.is_some() {
            Some(Error::NotSupported("an index has no groups"))
        } else if self.ouroblob.0.keys.order() != KeyOrder::Natural {
            Some(Error::NotSupported("groups need a namespace with keySorting: natural"))
        } else {
            None
        };
        if let Some(problem) = problem {
            return Groups(stream::iter([Err(problem)]).boxed_local());
        }
        let mut common = self.start.clone();
        while !common.is_empty() && (self.end.is_empty() || self.end > after(&common)) {
            common.pop();
        }
        let state = State { left: self.limit, walk: Self { limit: usize::MAX, ..self }, jump: None };
        let next = move |state: State<T>| {
            let (common, separator) = (common.clone(), separator.clone());
            async move {
                let State { mut walk, jump, left } = state;
                let left = left.checked_sub(1)?;
                if let Some(start) = jump {
                    // Nothing comes after the last character that there is
                    if start.is_empty() || !walk.end.is_empty() && start >= walk.end {
                        return None;
                    }
                    walk = Walk { start, found: None, ..walk };
                }
                let found = match walk.next().await? {
                    Ok(found) => found,
                    Err(error) => return Some((Err(error), State { walk, jump: None, left: 0 })),
                };
                let rest = &found.key()[common.len()..];
                Some(match rest.find(&separator) {
                    None => (Ok(Grouped::One(found)), State { walk, jump: None, left }),
                    Some(at) => {
                        let group = found.key()[..common.len() + at + separator.len()].to_owned();
                        let jump = Some(after(&group));
                        (Ok(Grouped::Group(group)), State { walk, jump, left })
                    }
                })
            }
        };
        Groups(stream::unfold(state, next).boxed_local())
    }
}
