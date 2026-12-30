use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use bytes::Bytes;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::stream;
use hyper::body::Frame;
use hyper::body::SizeHint;

use crate::ObjectReader;

/// What an answer says after its headers.
pub(crate) enum Body {
    Whole(Bytes),
    /// It comes in pieces, with so many bytes left if that is known.
    Pieces(Pin<Box<dyn Stream<Item = Result<Bytes, Broken>>>>, Option<u64>),
}

/// The rest of a body can't be sent. The connection is closed then, so that the client
/// knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the rest of the object can't be read")]
pub(crate) struct Broken;

impl Body {
    /// Sends what a reader has, which is that many bytes.
    pub(crate) fn from_reader(reader: impl ObjectReader, size: u64) -> Self {
        let pieces = stream::try_unfold(reader, async |mut reader| match reader.read().await {
            Ok(data) => Ok(data.map(|data| (data, reader))),
            Err(error) => {
                let source = std::error::Error::source(&error).map(ToString::to_string);
                tracing::warn!(%error, source, "the rest of an object can't be read");
                Err(Broken)
            }
        });
        Self::Pieces(Box::pin(pieces), Some(size))
    }

    /// Sends pieces after a first one. How many they are isn't known.
    pub(crate) fn from_pieces(first: Bytes, pieces: impl Stream<Item = Bytes> + 'static) -> Self {
        let pieces = stream::once(async { first }).chain(pieces);
        Self::Pieces(Box::pin(pieces.map(Ok)), None)
    }
}

impl Default for Body {
    fn default() -> Self {
        Self::Whole(Bytes::new())
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Self::Whole(text.into())
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = Broken;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Broken>>> {
        let piece = match &mut *self {
            Self::Whole(data) => (!data.is_empty()).then(|| Ok(std::mem::take(data))),
            Self::Pieces(pieces, left) => {
                let piece = ready!(pieces.poll_next_unpin(cx));
                let length = piece.as_ref().map_or(0, |piece| piece.as_ref().map_or(0, Bytes::len));
                *left = left.map(|left| left.saturating_sub(length as u64));
                piece
            }
        };
        Poll::Ready(piece.map(|piece| piece.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Whole(data) => SizeHint::with_exact(data.len() as u64),
            Self::Pieces(_, left) => left.map_or_else(SizeHint::default, SizeHint::with_exact),
        }
    }
}
