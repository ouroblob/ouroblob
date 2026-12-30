use std::future::poll_fn;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use hyper::body::Body;
use hyper::body::Incoming;

use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// How long a client may take to send more of a body.
const PATIENCE: Duration = Duration::from_secs(30);
/// How much of a body that nobody wants is read all the same, and for how long.
const MAX_DRAIN: u64 = 32 << 20;
const DRAIN_WITHIN: Duration = Duration::from_secs(10);

/// The body of a request, as it is sent.
#[derive(Debug)]
pub(crate) struct RequestBody {
    incoming: Incoming,
    /// Whether the client waits for a word before it sends the body.
    is_held_back: bool,
}

impl RequestBody {
    /// `expects_continue` is whether the client asks if it may send the body.
    pub(crate) fn new(incoming: Incoming, expects_continue: bool) -> Self {
        Self { incoming, is_held_back: expects_continue }
    }

    /// Returns its size, unless the client doesn't say.
    pub(crate) fn size(&self) -> Option<u64> {
        self.incoming.size_hint().exact()
    }

    /// Returns the next piece, or nothing at the end.
    pub(crate) async fn read(&mut self) -> Result<Option<Bytes>, S3Error> {
        self.is_held_back = false;
        loop {
            let frame = poll_fn(|cx| Pin::new(&mut self.incoming).poll_frame(cx));
            let too_slow =
                |_| S3Error::new(Code::RequestTimeout, "The body of the request did not come in time.");
            match compio::time::timeout(PATIENCE, frame).await.map_err(too_slow)? {
                None => return Ok(None),
                Some(Err(_)) => return Err(Self::wrong_size()),
                // Trailers of HTTP mean nothing
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data));
                    }
                }
            }
        }
    }

    /// Reads what is left, if it isn't too much. A client that still sends when the
    /// connection is closed may not see the answer.
    pub(crate) async fn drain(&mut self) {
        if self.is_held_back {
            return;
        }
        let read = async {
            let mut length = 0;
            while length < MAX_DRAIN
                && let Ok(Some(data)) = self.read().await
            {
                length += data.len() as u64;
            }
        };
        // If it takes longer, the connection is closed
        let _ = compio::time::timeout(DRAIN_WITHIN, read).await;
    }

    pub(crate) fn wrong_size() -> S3Error {
        S3Error::new(Code::IncompleteBody, "The body has another size than the request says.")
    }
}
