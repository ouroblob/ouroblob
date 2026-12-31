use std::fmt::Write;
use std::mem::take;

use bytes::Buf;
use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::runtime::ResumeUnwind;
use compio::runtime::spawn;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use hyper::Method;
use hyper::header::ETAG;
use quick_xml::Reader;
use quick_xml::escape::escape;
use quick_xml::events::Event;
use serde::Deserialize;

use crate::Bucket;
use crate::Error;
use crate::bucket::Call;
use crate::bucket::MAX_TEXT;
use crate::bucket::parse;

/// The size of all parts but the last one. S3 wants 5 MiB at least, and 10,000 parts at most.
pub(crate) const PART: usize = 8 << 20;
/// How many parts are sent at the same time.
const AT_ONCE: usize = 4;

/// Writes an object that is too large for memory: it has no more than 40 MiB there. The
/// object is there only once it is [finished](Self::finish).
///
/// If this is dropped, the server keeps the parts: [`Bucket::uploads`] finds them.
#[derive(Debug)]
#[must_use = "it is there only once it is finished"]
pub struct Upload {
    bucket: Bucket,
    name: String,
    id: String,
    /// What is not sent yet, and how much that is.
    pieces: Vec<Bytes>,
    waiting: usize,
    /// How many bytes and parts there are so far.
    length: u64,
    parts: u32,
    sending: FuturesUnordered<JoinHandle<Result<(u32, String), Error>>>,
    /// The parts that are there, with their tags.
    sent: Vec<(u32, String)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Started {
    upload_id: String,
}

impl Bucket {
    /// Starts to write an object in parts.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn upload(&self, name: &str) -> Result<Upload, Error> {
        let query = &[("uploads", "")];
        let call = Call { method: Method::POST, name, query, limit: MAX_TEXT, ..Call::default() };
        let Started { upload_id: id } = parse(&self.send(call).await?.body)?;
        Ok(Upload {
            bucket: self.clone(),
            name: name.to_owned(),
            id,
            pieces: Vec::new(),
            waiting: 0,
            length: 0,
            parts: 0,
            sending: FuturesUnordered::new(),
            sent: Vec::new(),
        })
    }
}

impl Upload {
    /// Adds data at the end. It waits while too much of what was added before is not sent.
    ///
    /// # Errors
    ///
    /// When a part can't be written. Then this can only be [aborted](Self::abort).
    pub async fn write(&mut self, mut data: Bytes) -> Result<(), Error> {
        self.length += data.len() as u64;
        while data.has_remaining() {
            let piece = data.split_to(data.len().min(PART - self.waiting));
            self.waiting += piece.len();
            self.pieces.push(piece);
            if self.waiting == PART {
                self.send().await?;
            }
        }
        Ok(())
    }

    /// Sends what waits as a part of its own, once fewer than the limit are being sent.
    async fn send(&mut self) -> Result<(), Error> {
        while self.sending.len() >= AT_ONCE {
            self.receive().await?;
        }
        self.parts += 1;
        let (number, pieces) = (self.parts, take(&mut self.pieces));
        self.waiting = 0;
        let (bucket, name, id) = (self.bucket.clone(), self.name.clone(), self.id.clone());
        self.sending.push(spawn(async move {
            let text = number.to_string();
            let query = &[("partNumber", &*text), ("uploadId", &*id)];
            let call = Call { method: Method::PUT, name: &name, query, body: &pieces, ..Call::default() };
            let answer = bucket.send(Call { limit: MAX_TEXT, ..call }).await?;
            let tag = answer.headers.get(ETAG).and_then(|tag| tag.to_str().ok());
            let no_tag = || Error::Unavailable("the server doesn't answer as S3 does".to_owned());
            Ok((number, tag.ok_or_else(no_tag)?.to_owned()))
        }));
        Ok(())
    }

    /// Waits until one more part is there.
    async fn receive(&mut self) -> Result<(), Error> {
        if let Some(part) = self.sending.next().await {
            self.sent.push(part.resume_unwind().expect("nobody cancels it")?);
        }
        Ok(())
    }

    /// Ends the object, and returns its length. It is there then. It replaces no other one, if
    /// the server can make sure of that.
    ///
    /// # Errors
    ///
    /// When a part can't be written, or the server refuses the object or can't be used. The
    /// object may be there all the same, also later.
    pub async fn finish(mut self) -> Result<u64, Error> {
        // One part must be there, also if it is empty
        if self.waiting > 0 || self.parts == 0 {
            self.send().await?;
        }
        while !self.sending.is_empty() {
            self.receive().await?;
        }
        self.sent.sort_unstable();
        let mut body = "<CompleteMultipartUpload>".to_owned();
        for (number, tag) in &self.sent {
            let part = (number, escape(tag));
            write!(body, "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", part.0, part.1)
                .expect("a string takes everything");
        }
        body += "</CompleteMultipartUpload>";
        let (query, body) = (&[("uploadId", &*self.id)], &[body.into()]);
        let finish = async |is_new| {
            let call = Call { method: Method::POST, name: &self.name, query, body, ..Call::default() };
            self.bucket.send(Call { limit: MAX_TEXT, takes_long: true, is_new, ..call }).await
        };
        let answer = match finish(true).await {
            // It can't make sure that nothing is replaced
            Err(Error::Refused { status: 501, .. }) => finish(false).await,
            answer => answer,
        };
        let result = match answer {
            // Anything can answer with 200, such as a proxy
            Ok(answer) if is_completed(&answer.body) => return Ok(self.length),
            Ok(_) => Err(Error::Unavailable("the server doesn't say that the object is there".to_owned())),
            Err(error) => Err(error),
        };
        // If the answer was lost, the upload is gone, and the object is there
        match self.bucket.length(&self.name).await {
            Ok(Some(length)) if length == self.length => Ok(length),
            _ => result,
        }
    }

    /// Gives up, and deletes the parts that are there.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used. The parts may stay then.
    pub async fn abort(self) -> Result<(), Error> {
        let Self { bucket, name, id, sending, .. } = self;
        // What is still sent could stay otherwise
        drop(sending);
        bucket.upload_abort(&name, &id).await
    }
}

/// Whether the server says that it has made an object of the parts.
fn is_completed(body: &[u8]) -> bool {
    let mut reader = Reader::from_reader(body);
    loop {
        match reader.read_event() {
            Ok(Event::Start(root) | Event::Empty(root)) => {
                return root.local_name().as_ref() == b"CompleteMultipartUploadResult";
            }
            // What can come before it
            Ok(Event::Decl(_) | Event::Text(_) | Event::Comment(_)) => {}
            _ => return false,
        }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/upload.rs"]
mod tests;
