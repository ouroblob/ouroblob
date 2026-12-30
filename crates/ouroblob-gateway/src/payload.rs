use std::future::poll_fn;
use std::pin::Pin;
use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use hyper::HeaderMap;
use hyper::body::Body;
use hyper::body::Incoming;
use md5::Digest;
use md5::Md5;
use sha2::Sha256;

use crate::auth::ChunkSigner;
use crate::auth::Content;
use crate::checksum::Checksum;
use crate::checksum::Sum;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// The body of a request. It is decoded and checked while it is read.
#[derive(Debug)]
pub(crate) struct Payload<'a> {
    body: &'a mut RequestBody,
    chunks: Option<Chunks>,
    /// How many bytes it has once it is decoded, and how many of them are still to come.
    size: u64,
    left: u64,
    md5: Md5,
    expected_md5: Option<Vec<u8>>,
    sha256: Option<(Sha256, [u8; 32])>,
    checksum: Option<Checksum>,
}

/// What was made of the data on the way.
#[derive(Debug)]
pub(crate) struct Digests {
    pub(crate) md5: [u8; 16],
    /// The checksum that the client sent. It is right.
    pub(crate) checksum: Option<Sum>,
}

impl<'a> Payload<'a> {
    pub(crate) fn new(
        body: &'a mut RequestBody,
        headers: &HeaderMap,
        content: Content,
    ) -> Result<Self, S3Error> {
        let (chunks, sha256) = match content {
            Content::Unsigned => (None, None),
            Content::Hash(expected) => (None, Some((Sha256::new(), expected))),
            Content::Chunks { signer, trailers } => (Some(Chunks::new(signer, trailers)), None),
        };
        let size = match chunks {
            Some(_) => {
                let size = headers.get("x-amz-decoded-content-length");
                size.and_then(|size| size.to_str().ok()?.parse().ok())
            }
            None => body.size(),
        };
        let no_size =
            || S3Error::new(Code::MissingContentLength, "The request must say how long its body is.");
        let size = size.ok_or_else(no_size)?;
        let expected_md5 = match headers.get("content-md5") {
            Some(md5) => {
                let md5 = BASE64_STANDARD.decode(md5).ok().filter(|md5| md5.len() == 16);
                Some(md5.ok_or_else(|| S3Error::new(Code::InvalidDigest, "The Content-MD5 is not valid."))?)
            }
            None => None,
        };
        let checksum = Checksum::find(headers)?;
        Ok(Self { body, chunks, size, left: size, md5: Md5::new(), expected_md5, sha256, checksum })
    }

    /// Ignores the checksum in the headers, as it is of something else than the body.
    pub(crate) fn without_checksum(self) -> Self {
        Self { checksum: None, ..self }
    }

    /// Returns how many bytes it has once it is decoded.
    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    /// Returns the next data, or nothing at the end. Before the end, nothing is sure to
    /// be right.
    pub(crate) async fn read(&mut self) -> Result<Option<Bytes>, S3Error> {
        loop {
            if let Some(chunks) = &mut self.chunks
                && let Some(data) = chunks.next()?
            {
                return self.take(data).map(Some);
            }
            match (self.body.read().await?, &mut self.chunks) {
                (Some(input), Some(chunks)) => chunks.feed(input),
                (Some(data), None) => return self.take(data).map(Some),
                (None, None) if self.left == 0 => return Ok(None),
                (None, Some(chunks)) if self.left == 0 && chunks.is_complete() => return Ok(None),
                (None, _) => return Err(RequestBody::wrong_size()),
            }
        }
    }

    /// Compares the data with everything that the client says about it, once all of it
    /// was read.
    pub(crate) fn finish(self) -> Result<Digests, S3Error> {
        if let Some((hash, expected)) = self.sha256
            && hash.finalize()[..] != expected
        {
            let message = "The x-amz-content-sha256 header does not match the body.";
            return Err(S3Error::new(Code::XAmzContentSHA256Mismatch, message));
        }
        let md5 = self.md5.finalize();
        if self.expected_md5.is_some_and(|expected| expected != md5[..]) {
            return Err(S3Error::new(Code::BadDigest, "The Content-MD5 does not match the body."));
        }
        let trailer = |name: &str| self.chunks.as_ref().and_then(|chunks| chunks.trailer(name));
        let checksum = match self.checksum {
            Some(checksum) => Some(checksum.check(trailer)?),
            None => None,
        };
        Ok(Digests { md5: md5.into(), checksum })
    }

    /// Reads everything at once, up to a limit, and checks it.
    pub(crate) async fn read_all(mut self, limit: u64) -> Result<Vec<u8>, S3Error> {
        if self.size > limit {
            return Err(S3Error::new(Code::MaxMessageLengthExceeded, "The request is too long."));
        }
        let mut all = Vec::new();
        while let Some(data) = self.read().await? {
            all.extend_from_slice(&data);
        }
        self.finish()?;
        Ok(all)
    }

    fn take(&mut self, data: Bytes) -> Result<Bytes, S3Error> {
        self.left = self.left.checked_sub(data.len() as u64).ok_or_else(RequestBody::wrong_size)?;
        self.md5.update(&data);
        if let Some((hash, _)) = &mut self.sha256 {
            hash.update(&data);
        }
        if let Some(checksum) = &mut self.checksum {
            checksum.update(&data);
        }
        Ok(data)
    }
}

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

/// The longest line that starts a chunk or has a trailer.
const MAX_LINE: usize = 1024;
/// The most trailers. Clients send a checksum and a signature.
const MAX_TRAILERS: usize = 8;
const SIGNATURE_TRAILER: &str = "x-amz-trailer-signature";

/// Takes the data out of a body that is encoded as `aws-chunked`: each chunk starts
/// with a line that has its size, and maybe its signature. An empty chunk is the last
/// one, and trailers may come after it.
#[derive(Debug)]
pub(crate) struct Chunks {
    signer: Option<ChunkSigner>,
    may_have_trailers: bool,
    /// What has come and isn't decoded yet.
    input: Bytes,
    /// The start of a line whose end is still to come.
    line: Vec<u8>,
    state: State,
    /// The hash of the data of the chunk so far, and the signature that it should have.
    chunk: (Sha256, String),
    trailers: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// The line that starts a chunk comes next.
    Start,
    /// This many bytes of the chunk come next.
    Data(u64),
    /// The end of the line after the data comes next.
    DataEnd,
    /// Trailers come next, or an empty line, which is the end.
    Trailers,
    End,
}

impl Chunks {
    pub(crate) fn new(signer: Option<ChunkSigner>, may_have_trailers: bool) -> Self {
        Self {
            signer,
            may_have_trailers,
            input: Bytes::new(),
            line: Vec::new(),
            state: State::Start,
            chunk: Default::default(),
            trailers: Vec::new(),
        }
    }

    /// Adds what comes next of the body, once [`next`](Self::next) has nothing more.
    pub(crate) fn feed(&mut self, input: Bytes) {
        debug_assert!(self.input.is_empty(), "the last input is not used yet");
        self.input = input;
    }

    /// Whether the last chunk and the trailers have come.
    pub(crate) fn is_complete(&self) -> bool {
        self.state == State::End
    }

    /// Returns a trailer by its name in lower case.
    pub(crate) fn trailer(&self, name: &str) -> Option<&str> {
        self.trailers.iter().find(|(found, _)| found == name).map(|(_, value)| value.as_str())
    }

    /// Returns the next data, or nothing if it needs more input for that. The signature
    /// of a chunk is only checked after its data.
    pub(crate) fn next(&mut self) -> Result<Option<Bytes>, S3Error> {
        loop {
            if let State::Data(left) = self.state {
                if self.input.is_empty() {
                    return Ok(None);
                }
                let length = left.min(self.input.len() as u64);
                let data = self.input.split_to(length as usize);
                if self.signer.is_some() {
                    self.chunk.0.update(&data);
                }
                self.state = if length == left { State::DataEnd } else { State::Data(left - length) };
                return Ok(Some(data));
            }
            if self.state == State::End && !self.input.is_empty() {
                return Err(wrong_chunks());
            }
            let Some(line) = self.next_line()? else { return Ok(None) };
            self.state = match self.state {
                State::Start => self.start_chunk(&line)?,
                State::DataEnd if line.is_empty() => {
                    self.check_chunk()?;
                    State::Start
                }
                State::Trailers if line.is_empty() => {
                    self.check_trailers()?;
                    State::End
                }
                State::Trailers => self.add_trailer(&line)?,
                State::Data(_) | State::DataEnd | State::End => return Err(wrong_chunks()),
            };
        }
    }

    /// Returns the next line without its end, or nothing if that is still to come.
    fn next_line(&mut self) -> Result<Option<String>, S3Error> {
        while let Some(feed) = self.input.iter().position(|byte| *byte == b'\n') {
            self.extend_line(feed + 1)?;
            if self.line.ends_with(b"\r\n") {
                let line = String::from_utf8(std::mem::take(&mut self.line)).map_err(|_| wrong_chunks())?;
                // Some clients end a trailer with one more line feed
                return Ok(Some(line.trim_end_matches(['\r', '\n']).to_owned()));
            }
        }
        self.extend_line(self.input.len())?;
        Ok(None)
    }

    fn extend_line(&mut self, length: usize) -> Result<(), S3Error> {
        if self.line.len() + length > MAX_LINE {
            return Err(wrong_chunks());
        }
        self.line.extend_from_slice(&self.input.split_to(length));
        Ok(())
    }

    fn start_chunk(&mut self, line: &str) -> Result<State, S3Error> {
        let (size, extension) = line.split_once(';').unwrap_or((line, ""));
        let size = u64::from_str_radix(size, 16).map_err(|_| wrong_chunks())?;
        let signature = extension.strip_prefix("chunk-signature=").unwrap_or_default();
        self.chunk = (Sha256::new(), signature.to_owned());
        if size > 0 {
            return Ok(State::Data(size));
        }
        self.check_chunk()?;
        Ok(State::Trailers)
    }

    fn check_chunk(&mut self) -> Result<(), S3Error> {
        let (hash, signature) = std::mem::take(&mut self.chunk);
        if let Some(signer) = &mut self.signer
            && !signer.verify_chunk(hash, &signature)
        {
            return Err(wrong_signature());
        }
        Ok(())
    }

    fn add_trailer(&mut self, line: &str) -> Result<State, S3Error> {
        let trailer = line.split_once(':').filter(|_| self.trailers.len() < MAX_TRAILERS);
        let Some((name, value)) = trailer.filter(|_| self.may_have_trailers) else {
            return Err(S3Error::new(Code::MalformedTrailerError, "The trailers of the body are wrong."));
        };
        self.trailers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
        Ok(State::Trailers)
    }

    fn check_trailers(&mut self) -> Result<(), S3Error> {
        let signature = self.trailer(SIGNATURE_TRAILER).unwrap_or_default().to_owned();
        self.trailers.retain(|(name, _)| name != SIGNATURE_TRAILER);
        let lines: String = self.trailers.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
        if let Some(signer) = &mut self.signer
            && self.may_have_trailers
            && !signer.verify_trailers(&lines, &signature)
        {
            return Err(wrong_signature());
        }
        Ok(())
    }
}

fn wrong_chunks() -> S3Error {
    S3Error::new(Code::IncompleteBody, "The body is not encoded as aws-chunked, or its size is wrong.")
}

fn wrong_signature() -> S3Error {
    S3Error::new(Code::SignatureDoesNotMatch, "The signature of a chunk or of the trailers does not match.")
}

#[cfg(test)]
#[path = "tests/payload.rs"]
mod tests;
