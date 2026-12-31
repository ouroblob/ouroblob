use std::fmt;
use std::rc::Rc;

use ouroblob_meta::HIDDEN;
#[cfg(any(test, compio_sim))]
use ouroblob_meta::MemoryKeys;
#[cfg(any(test, compio_sim))]
use ouroblob_meta::MemoryMeta;
#[cfg(not(any(test, compio_sim)))]
use ouroblob_meta::OxiaKeys;
#[cfg(not(any(test, compio_sim)))]
use ouroblob_meta::OxiaMeta;
use ouroblob_types::Uuid;

use crate::Error;
use crate::IntoValue;
use crate::Put;
use crate::Result;
use crate::objects::Client;

/// The state of the cluster and the records of its data.
#[cfg(not(any(test, compio_sim)))]
pub(crate) type Meta = OxiaMeta;
#[cfg(any(test, compio_sim))]
pub(crate) type Meta = MemoryMeta;
pub(crate) type Catalog = ouroblob_catalog::RecordCatalog<Meta>;

/// The keys of users.
#[cfg(not(any(test, compio_sim)))]
pub(crate) type UserKeys = OxiaKeys;
#[cfg(any(test, compio_sim))]
pub(crate) type UserKeys = MemoryKeys;

/// Stores values of any size under keys, and finds them again.
///
/// Clones are the same client. It stays on the thread that made it.
#[derive(Clone)]
pub struct Ouroblob(pub(crate) Rc<Inner>);

pub(crate) struct Inner {
    /// Writes and reads the data.
    pub(crate) client: Client<Catalog, Meta>,
    pub(crate) meta: Meta,
    pub(crate) keys: UserKeys,
    /// The id of the namespace of the keys.
    pub(crate) namespace: Uuid,
}

impl fmt::Debug for Ouroblob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Ouroblob({})", self.0.namespace)
    }
}

impl Ouroblob {
    /// Makes a client of its parts. The namespace of the keys has this id.
    #[doc(hidden)]
    pub fn new(client: Client<Catalog, Meta>, meta: Meta, keys: UserKeys, namespace: Uuid) -> Self {
        Self(Rc::new(Inner { client, meta, keys, namespace }))
    }

    /// Stores a value under a key, and replaces the one that is there. Nobody sees it before all
    /// of it is stored. If it fails, or isn't awaited to its end, the old value stays.
    ///
    /// ```no_run
    /// # async fn example(ouroblob: ouroblob::Ouroblob) -> ouroblob::Result<()> {
    /// let first = ouroblob.put("cat", "meow").attribute("kind", "sound").await?;
    /// ouroblob.put("cat", "purr").if_version(first.version.id).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when the condition isn't met, [`Error::Input`] when the stream with the
    /// value fails, and [`Error::Unknown`] when the answer to the last step was lost.
    pub fn put<How>(&self, key: impl Into<String>, value: impl IntoValue<How>) -> Put {
        Put::new(self.clone(), key.into(), value.into_value())
    }
}

/// Refuses a key that no user can have.
pub(crate) fn check_key(key: &str) -> Result<()> {
    if key.is_empty() || key.starts_with(HIDDEN) {
        return Err(Error::Invalid(format!("{key:?} can't be a key: it is empty or starts with {HIDDEN}")));
    }
    Ok(())
}

/// Refuses the name of an index that no user can have.
pub(crate) fn check_index(name: &str) -> Result<()> {
    let ours = HIDDEN.trim_end_matches('/');
    if name.is_empty() || name.contains('/') || name.starts_with(ours) {
        let reason = format!("{name:?} can't be an index: it is empty, has a /, or starts with {ours}");
        return Err(Error::Invalid(reason));
    }
    Ok(())
}
