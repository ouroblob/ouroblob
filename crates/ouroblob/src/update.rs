use futures_util::FutureExt;
use futures_util::future::LocalBoxFuture;
use ouroblob_catalog::ValueRecord;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::Stopwatch;

use crate::Error;
use crate::Ouroblob;
use crate::PutResult;
use crate::Result;
use crate::ouroblob::check_key;
use crate::write::KeyWrite;

/// Changes what is said about a value: see [`Ouroblob::update`]. Nothing happens before it is
/// awaited.
#[must_use = "nothing happens before it is awaited"]
#[derive(Debug)]
pub struct Update {
    ouroblob: Ouroblob,
    key: String,
    /// The names, each with the new text, or nothing if it goes away.
    changes: Vec<(String, Option<String>)>,
    partition: Option<String>,
    expected: Option<i64>,
}

impl Update {
    pub(crate) fn new(ouroblob: Ouroblob, key: String) -> Self {
        Self { ouroblob, key, changes: Vec::new(), partition: None, expected: None }
    }

    /// Says something about the value, or something else than before.
    pub fn attribute(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.changes.push((name.into(), Some(value.into())));
        self
    }

    /// Doesn't say this any more. It is fine if it wasn't said.
    pub fn remove_attribute(mut self, name: impl Into<String>) -> Self {
        self.changes.push((name.into(), None));
        self
    }

    /// Only does it if the version with this [id](crate::Version::id) is there.
    pub fn if_version(self, id: i64) -> Self {
        Self { expected: Some(id), ..self }
    }

    /// Looks for the key in this partition.
    pub fn partition(self, partition: impl Into<String>) -> Self {
        Self { partition: Some(partition.into()), ..self }
    }

    async fn run(self) -> Result<PutResult> {
        let Self { ouroblob, key, changes, partition, expected } = self;
        check_key(&key)?;
        let place = KeyPlace { partition: partition.clone(), index: None };
        let conflict = |found| if expected.is_some() { Error::Conflict { found } } else { Error::NotFound };
        loop {
            let found = ouroblob.0.keys.get(&key, Nearest::Equal, &place).await?;
            let found = found.ok_or_else(|| conflict(None))?;
            let before = &found.version;
            if expected.is_some_and(|expected| expected != before.id) {
                return Err(conflict(Some(before.clone().into())));
            }
            let mut value = ValueRecord::decode(&key, &found.value)?;
            for (name, text) in &changes {
                match text {
                    Some(text) => value.attributes.insert(name.clone(), text.clone()),
                    None => value.attributes.remove(name),
                };
            }
            let put = KeyPut {
                key: key.clone(),
                value: value.encode(&found.value).into(),
                expected: Expected::Version(before.id),
                partition: partition.clone(),
                steps: Vec::new(),
                // Oxia forgets those that it isn't given again
                indexes: value.indexes,
                is_ephemeral: before.session.is_some(),
            };
            let is_ours =
                |now: &ouroblob_meta::KeyRecord| now.version.id != before.id && now.value == put.value;
            // The key has the data all the time, so nobody deletes that meanwhile
            match ouroblob.0.key_write(&put, Some(before), is_ours, Stopwatch::start()).await? {
                KeyWrite::Done(result) => return Ok(result),
                KeyWrite::Changed { .. } if expected.is_none() => {}
                KeyWrite::Changed { was_ours: true, .. } => {
                    let reason = "no answer came, and others have changed the key since";
                    return Err(Error::Unknown(reason.to_owned()));
                }
                KeyWrite::Changed { found, .. } => {
                    return Err(conflict(found.map(|found| found.version.into())));
                }
            }
        }
    }
}

impl IntoFuture for Update {
    type Output = Result<PutResult>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        self.run().boxed_local()
    }
}
