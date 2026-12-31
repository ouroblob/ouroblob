use std::convert::Infallible;
use std::marker::PhantomData;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::LocalBoxFuture;
use futures_util::future::try_join;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::ValueOwner;
use ouroblob_catalog::ValueRecord;
use ouroblob_catalog::piece_index;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;
use ouroblob_types::Uuid;

use crate::Attributes;
use crate::Error;
use crate::Ouroblob;
use crate::PutResult;
use crate::Result;
use crate::Value;
use crate::ouroblob::check_index;
use crate::ouroblob::check_key;
use crate::write::KeyWrite;
use crate::write::NewPiece;
use crate::write::check_size;
use crate::write::value_of;

/// Stores a value: see [`Ouroblob::put`]. Nothing happens before it is awaited.
///
/// `C` says whether it has a condition, or its key gets numbers.
#[must_use = "nothing happens before it is awaited"]
#[derive(Debug)]
pub struct Put<C = Always>(Box<Request>, PhantomData<C>);

/// A [`Put`] that replaces whatever is there.
#[derive(Debug)]
pub struct Always(Infallible);
/// A [`Put`] with a condition.
#[derive(Debug)]
pub struct If(Infallible);
/// A [`Put`] whose key gets numbers.
#[derive(Debug)]
pub struct Numbered(Infallible);

#[derive(Debug)]
struct Request {
    ouroblob: Ouroblob,
    key: String,
    value: Value,
    attributes: Attributes,
    indexes: Vec<(String, String)>,
    partition: Option<String>,
    steps: Option<Vec<u64>>,
    is_ephemeral: bool,
    expected: Expected,
}

impl Put {
    pub(crate) fn new(ouroblob: Ouroblob, key: String, value: Value) -> Self {
        let request = Request {
            ouroblob,
            key,
            value,
            attributes: Attributes::new(),
            indexes: Vec::new(),
            partition: None,
            steps: None,
            is_ephemeral: false,
            expected: Expected::Any,
        };
        Self(Box::new(request), PhantomData)
    }

    /// Keeps the key together with all others of this partition, on one server. Whoever reads or
    /// deletes it has to name the partition, too.
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.0.partition = Some(partition.into());
        self
    }

    /// Only stores it if the version with this [id](crate::Version::id) is there.
    pub fn if_version(mut self, id: i64) -> Put<If> {
        self.0.expected = Expected::Version(id);
        Put(self.0, PhantomData)
    }

    /// Only stores it if there is no such key.
    pub fn if_absent(mut self) -> Put<If> {
        self.0.expected = Expected::Absent;
        Put(self.0, PhantomData)
    }

    /// Adds a number to the key for each step, such as `log-00000000000000000007` for one. Each is
    /// as much higher than in the last key of this kind as its step says, and the first step isn't
    /// 0. The keys keep to the partition: see [`partition`](Self::partition).
    ///
    /// No other key may start with this one, `-` and a digit, such as `log-1` next to `log`: Oxia
    /// takes the next number from whatever comes last there. The numbers would be wrong then, and a
    /// key could come again and replace an older value.
    ///
    /// Oxia takes no condition together with numbers. So if a connection breaks, the value can be there
    /// under two keys, also if this returns the first of them, and whoever puts it again after
    /// [`Error::Unknown`] can have it once more. For a log without doubles, take a
    /// [journal](Ouroblob::journal).
    pub fn sequence(
        mut self,
        partition: impl Into<String>,
        steps: impl IntoIterator<Item = u64>,
    ) -> Put<Numbered> {
        self.0.partition = Some(partition.into());
        self.0.steps = Some(steps.into_iter().collect());
        Put(self.0, PhantomData)
    }
}

impl Put<If> {
    /// Keeps the key together with all others of this partition, on one server. Whoever reads or
    /// deletes it has to name the partition, too.
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.0.partition = Some(partition.into());
        self
    }
}

impl<C> Put<C> {
    /// Says something about the value. The same name again replaces what it said.
    pub fn attribute(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.0.attributes.insert(name.into(), value.into());
        self
    }

    /// Lets the value be found by another key, too, in the index with this name: see
    /// [`Find::by_index`](crate::Find::by_index). Several values can have the same key there.
    pub fn index(mut self, name: impl Into<String>, key: impl Into<String>) -> Self {
        self.0.indexes.push((name.into(), key.into()));
        self
    }

    /// Lets the key go away once this client is closed, or isn't heard of for some seconds.
    pub fn ephemeral(mut self) -> Self {
        self.0.is_ephemeral = true;
        self
    }
}

impl<C> IntoFuture for Put<C> {
    type Output = Result<PutResult>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        self.0.run().boxed_local()
    }
}

impl Request {
    async fn run(self) -> Result<PutResult> {
        let Self { ouroblob, key, value, attributes, mut indexes, partition, steps, is_ephemeral, expected } =
            self;
        let inner = &*ouroblob.0;
        check_key(&key)?;
        indexes.iter().try_for_each(|(name, _)| check_index(name))?;
        if steps.as_ref().is_some_and(|steps| steps.first().is_none_or(|first| *first == 0)) {
            return Err(Error::Invalid("a sequence needs a first step that isn't 0".to_owned()));
        }
        let (id, is_numbered) = (Uuid::new_v4(), steps.is_some());
        if is_numbered {
            indexes.push(piece_index(id));
        }
        let (namespace, pieces) = (inner.namespace, vec![id]);
        let owner = ValueOwner { namespace, pieces, partition: partition.as_deref(), key: &key, is_numbered };
        let owner = ChunkOwner::value(&owner)?;
        // Its piece is as new as itself
        let mut record = ValueRecord {
            write: id,
            replaced: Vec::new(),
            attributes,
            pieces: Vec::new(),
            indexes: indexes.clone(),
            partition: partition.clone(),
        };
        // Before all the data is written in vain
        check_size(&record)?;
        // Only what is there now is ever replaced. So a write that is stuck somewhere does nothing
        // any more once others have written the key
        let place = KeyPlace { partition: partition.clone(), index: None };
        let look = async || Ok(inner.keys.get(&key, Nearest::Equal, &place).await?);
        let (piece, mut before) = if is_numbered {
            (inner.piece_write(&owner, id, value).await?, None)
        } else if expected == Expected::Any {
            try_join(inner.piece_write(&owner, id, value), look()).await?
        } else {
            let before = look().await?;
            let is_met = match (expected, &before) {
                (Expected::Version(id), Some(before)) => before.version.id == id,
                (_, before) => expected == Expected::Absent && before.is_none(),
            };
            if !is_met {
                return Err(Error::Conflict { found: before.map(|before| before.version.into()) });
            }
            (inner.piece_write(&owner, id, value).await?, before)
        };
        let NewPiece { piece, started, late_owner, late } = piece;
        record.pieces.push(piece);
        let steps = steps.unwrap_or_default();
        let value = Bytes::new();
        let mut put = KeyPut { key: key.clone(), value, expected, partition, steps, indexes, is_ephemeral };
        let result = loop {
            if is_numbered {
                put.value = record.encode(&[]).into();
                break inner.numbered_write(&put, id, started).await?;
            }
            put.expected = match &before {
                Some(before) => Expected::Version(before.version.id),
                None => Expected::Absent,
            };
            let replaced = before.as_ref().and_then(value_of);
            record.replaced.clear();
            replaced.iter().for_each(|replaced| record.replace(replaced));
            put.value = record.encode(&[]).into();
            match inner.key_write(&put, before.as_ref(), id, started).await? {
                KeyWrite::Done(result) => break result,
                // It replaces what others have written since
                KeyWrite::Changed(found) if expected == Expected::Any => before = found,
                // What was in the way is gone again. If the client of Oxia has sent the write twice, that was
                // ours, so another try could bring back what somebody has deleted
                KeyWrite::Changed(None) if expected == Expected::Absent => {
                    let reason = "the key was there, but is gone again";
                    return Err(Error::Unknown(reason.to_owned()));
                }
                KeyWrite::Changed(found) => {
                    return Err(Error::Conflict { found: found.map(|found| found.version.into()) });
                }
            }
        };
        inner.client.add_late(late_owner, late).await;
        Ok(result)
    }
}
