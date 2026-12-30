use compio::runtime::JoinHandle;
use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedSender;
use futures_util::StreamExt;
use ouroblob_shelf::Error;
use ouroblob_shelf::Volume;

/// Closes the volumes that get no more chunks, while the others go on.
#[derive(Debug)]
pub(crate) struct Closer {
    volumes: UnboundedSender<Volume>,
    task: JoinHandle<()>,
}

impl Closer {
    pub(crate) fn new() -> Self {
        let (volumes, closed) = mpsc::unbounded();
        let task = compio::runtime::spawn(closed.for_each_concurrent(None, close));
        Self { volumes, task }
    }

    /// Returns where the volumes go.
    pub(crate) fn volumes(&self) -> UnboundedSender<Volume> {
        self.volumes.clone()
    }

    /// Waits until all are closed, also those that somebody still uses.
    pub(crate) async fn finish(self) {
        drop(self.volumes);
        // It can only be cancelled with the slot
        let _ = self.task.await;
    }
}

async fn close(volume: Volume) {
    let id = volume.id();
    match volume.close().await {
        // Whoever wrote to it knows why
        Ok(()) | Err(Error::NotWritable { .. }) => {}
        // It stays without an end, so that others know that something may be missing
        Err(error) => tracing::error!(volume = %id, %error, "the disk may have lost chunks of the volume"),
    }
}
