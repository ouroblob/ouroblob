use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use bytes::Bytes;
use bytes::BytesMut;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::LocalBoxStream;

use crate::Error;
use crate::Result;

/// The most that [`ValueStream::bytes`] collects.
const MAX_BYTES: u64 = 64 << 20;

/// What can be put: `Bytes`, `&str`, `String`, `Vec<u8>`, or any stream of `Bytes` or
/// `Result<Bytes, E>`. If a stream can be cut off, it must yield an error then, or the value looks
/// whole.
///
/// `How` is found by the compiler, and nobody has to write it.
pub trait IntoValue<How> {
    /// Makes a value of it.
    fn into_value(self) -> Value;
}

/// A value to be put: see [`IntoValue`].
pub struct Value(pub(crate) Data);

/// The data of a value to be put.
pub(crate) enum Data {
    Whole(Bytes),
    Stream(LocalBoxStream<'static, Result<Bytes, Box<dyn StdError + Send + Sync>>>),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Data::Whole(bytes) => write!(f, "Value({} bytes)", bytes.len()),
            Data::Stream(_) => f.write_str("Value(stream)"),
        }
    }
}

/// How [`IntoValue`] takes what is there at once.
#[derive(Debug)]
pub struct Whole(Infallible);
/// How [`IntoValue`] takes a stream that can't fail.
#[derive(Debug)]
pub struct Pieces(Infallible);
/// How [`IntoValue`] takes a stream that can fail.
#[derive(Debug)]
pub struct Results(Infallible);

impl IntoValue<Whole> for Bytes {
    fn into_value(self) -> Value {
        Value(Data::Whole(self))
    }
}

impl IntoValue<Whole> for &str {
    fn into_value(self) -> Value {
        self.to_owned().into_value()
    }
}

impl IntoValue<Whole> for String {
    fn into_value(self) -> Value {
        Bytes::from(self).into_value()
    }
}

impl IntoValue<Whole> for Vec<u8> {
    fn into_value(self) -> Value {
        Bytes::from(self).into_value()
    }
}

impl<S: Stream<Item = Bytes> + 'static> IntoValue<Pieces> for S {
    fn into_value(self) -> Value {
        Value(Data::Stream(self.map(Ok).boxed_local()))
    }
}

impl<S, E> IntoValue<Results> for S
where
    S: Stream<Item = Result<Bytes, E>> + 'static,
    E: Into<Box<dyn StdError + Send + Sync>> + 'static,
{
    fn into_value(self) -> Value {
        Value(Data::Stream(self.map_err(Into::into).boxed_local()))
    }
}

/// The data of a value that was found, as a stream of its bytes. They come from the nodes as they
/// are read. If something fails, the last item is an error, so whoever comes to the end without
/// one has all of it.
pub struct ValueStream {
    /// How many bytes are still to come.
    left: u64,
    pieces: LocalBoxStream<'static, Result<Bytes>>,
}

impl fmt::Debug for ValueStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ValueStream({} bytes)", self.left)
    }
}

impl ValueStream {
    /// It yields `size` bytes, unless it fails.
    pub(crate) fn new(size: u64, pieces: impl Stream<Item = Result<Bytes>> + 'static) -> Self {
        Self { left: size, pieces: pieces.boxed_local() }
    }

    /// Reads all that is still to come, if that isn't more than 64 MiB.
    ///
    /// # Errors
    ///
    /// [`Error::TooLarge`] if it is more, before anything is read, or when it can't be read.
    pub async fn bytes(self) -> Result<Bytes> {
        self.bytes_up_to(MAX_BYTES).await
    }

    /// Reads all that is still to come, if that isn't more than `limit` bytes.
    ///
    /// # Errors
    ///
    /// Like [`Self::bytes`].
    pub async fn bytes_up_to(mut self, limit: u64) -> Result<Bytes> {
        let size = usize::try_from(self.left).ok().filter(|_| self.left <= limit);
        let size = size.ok_or(Error::TooLarge { limit })?;
        let Some(first) = self.try_next().await? else { return Ok(Bytes::new()) };
        if first.len() == size {
            return Ok(first);
        }
        let mut all = BytesMut::with_capacity(size);
        all.extend_from_slice(&first);
        while let Some(piece) = self.try_next().await? {
            all.extend_from_slice(&piece);
        }
        Ok(all.freeze())
    }
}

impl Stream for ValueStream {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let piece = ready!(self.pieces.poll_next_unpin(cx));
        Poll::Ready(match piece {
            Some(Ok(piece)) => {
                self.left = self.left.saturating_sub(piece.len() as u64);
                Some(Ok(piece))
            }
            // Whoever comes to the end without an error has all of it, whatever goes wrong below
            None if self.left > 0 => {
                self.left = 0;
                Some(Err(Error::Unavailable("the value has ended too early".to_owned())))
            }
            end => {
                self.left = 0;
                end
            }
        })
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/value.rs"]
mod tests;
