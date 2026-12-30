use std::convert::Infallible;

use futures_channel::mpsc;
use futures_channel::oneshot;

use crate::StoreError;

/// Runs work that goes on when nobody waits for it any more, as when the client is gone.
#[derive(Clone, Debug)]
pub(crate) struct Background {
    /// It sends nothing, but tells when it is gone.
    _running: mpsc::UnboundedSender<Infallible>,
}

/// Ends once there is no [`Background`] any more, and all of its work is done.
pub(crate) type Running = mpsc::UnboundedReceiver<Infallible>;

impl Background {
    pub(crate) fn new() -> (Self, Running) {
        let (_running, ended) = mpsc::unbounded();
        (Self { _running }, ended)
    }

    /// Does the work to its end, also if this is dropped before.
    pub(crate) async fn finish<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, StoreError>> + 'static,
    ) -> Result<T, StoreError> {
        let (sender, receiver) = oneshot::channel();
        let running = self.clone();
        let task = async move {
            if let Err(Err(error)) = sender.send(work.await) {
                tracing::debug!(%error, "something failed after its client had gone");
            }
            drop(running);
        };
        compio::runtime::spawn(task).detach();
        receiver.await.unwrap_or_else(|_| Err(StoreError::Other("a panic ended it".into())))
    }
}

#[cfg(test)]
#[path = "tests/background.rs"]
mod tests;
