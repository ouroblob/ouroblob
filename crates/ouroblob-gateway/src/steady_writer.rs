use bytes::Bytes;

use crate::StoreError;
use crate::Writer;
use crate::background::Background;

/// Writes data that nobody needs if the client goes away, until it is closed.
#[derive(Debug)]
pub(crate) struct SteadyWriter<W> {
    writer: W,
    background: Background,
}

impl<W> SteadyWriter<W> {
    pub(crate) fn new(writer: W, background: Background) -> Self {
        Self { writer, background }
    }
}

impl<W: Writer> Writer for SteadyWriter<W> {
    type Written = W::Written;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        self.writer.write(data).await
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<W::Written, StoreError> {
        let Self { writer, background } = self;
        background.finish(writer.close(etag, checksum)).await
    }
}
