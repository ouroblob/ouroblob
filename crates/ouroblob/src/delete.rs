use futures_util::FutureExt;
use futures_util::future::LocalBoxFuture;
use ouroblob_meta::Deleted;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::Stopwatch;

use crate::Error;
use crate::Ouroblob;
use crate::Result;
use crate::ouroblob::check_key;
use crate::write::REPEATED_AFTER;

/// Deletes a key: see [`Ouroblob::delete`]. Nothing happens before it is awaited.
#[must_use = "nothing happens before it is awaited"]
#[derive(Debug)]
pub struct Delete {
    ouroblob: Ouroblob,
    key: String,
    partition: Option<String>,
    expected: Expected,
}

impl Delete {
    pub(crate) fn new(ouroblob: Ouroblob, key: String) -> Self {
        Self { ouroblob, key, partition: None, expected: Expected::Any }
    }

    /// Only deletes the version with this [id](crate::Version::id).
    pub fn if_version(self, id: i64) -> Self {
        Self { expected: Expected::Version(id), ..self }
    }

    /// Looks for the key in this partition.
    pub fn partition(self, partition: impl Into<String>) -> Self {
        Self { partition: Some(partition.into()), ..self }
    }

    async fn run(self) -> Result<()> {
        let Self { ouroblob, key, partition, expected } = self;
        check_key(&key)?;
        let keys = &ouroblob.0.keys;
        let asked = Stopwatch::start();
        let deleted = keys.delete(&key, expected, partition.as_deref()).await;
        // The first try may have done it, and only its answer was lost
        let was_repeated = asked.elapsed() >= REPEATED_AFTER;
        // Without a condition, it doesn't matter who has deleted it
        let is_any = expected == Expected::Any;
        match deleted {
            Ok(Deleted::Done) => Ok(()),
            Ok(Deleted::Nothing) if is_any && was_repeated => Ok(()),
            Ok(Deleted::Nothing) if is_any => Err(Error::NotFound),
            // What is there now can be from after our delete, however often it was written
            Ok(Deleted::Nothing | Deleted::Unexpected) if was_repeated => {
                Err(Error::Unknown("no answer came at first, and this version is gone now".to_owned()))
            }
            Ok(Deleted::Nothing | Deleted::Unexpected) => {
                let place = KeyPlace { partition, index: None };
                let found = keys.get(&key, Nearest::Equal, &place).await?;
                Err(Error::Conflict { found: found.map(|found| found.version.into()) })
            }
            Err(error) => Err(Error::of_write(error)),
        }
    }
}

impl IntoFuture for Delete {
    type Output = Result<()>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        self.run().boxed_local()
    }
}

/// Deletes a range of keys: see [`Ouroblob::delete_range`]. Nothing happens before it is awaited.
#[must_use = "nothing happens before it is awaited"]
#[derive(Debug)]
pub struct DeleteRange {
    ouroblob: Ouroblob,
    start: String,
    end: String,
    partition: Option<String>,
}

impl DeleteRange {
    pub(crate) fn new(ouroblob: Ouroblob, start: String, end: String) -> Self {
        Self { ouroblob, start, end, partition: None }
    }

    /// Only deletes keys on the server that has this partition. There can be some of others, too.
    pub fn partition(self, partition: impl Into<String>) -> Self {
        Self { partition: Some(partition.into()), ..self }
    }
}

impl IntoFuture for DeleteRange {
    type Output = Result<()>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let Self { ouroblob, start, end, partition } = self;
        let run = async move {
            let deleted = ouroblob.0.keys.delete_range(&start, &end, partition.as_deref()).await;
            // Some shards may have done it
            deleted.map_err(Error::of_write)
        };
        run.boxed_local()
    }
}
