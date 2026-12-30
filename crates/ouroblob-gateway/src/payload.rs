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

use crate::checksum::Algorithm;
use crate::checksum::Checksum;
use crate::chunks::Chunks;
use crate::content::Content;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

/// How long a client may take to send more of a body.
const PATIENCE: Duration = Duration::from_secs(30);

/// The body of a request. It is decoded and checked while it is read.
#[derive(Debug)]
pub(crate) struct Payload {
    incoming: Incoming,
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
    pub(crate) checksum: Option<(Algorithm, String)>,
}

impl Payload {
    pub(crate) fn new(incoming: Incoming, headers: &HeaderMap, content: Content) -> Result<Self, S3Error> {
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
            None => incoming.size_hint().exact(),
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
        Ok(Self { incoming, chunks, size, left: size, md5: Md5::new(), expected_md5, sha256, checksum })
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
            match (self.next_frame().await?, &mut self.chunks) {
                (Some(input), Some(chunks)) => chunks.feed(input),
                (Some(data), None) => return self.take(data).map(Some),
                (None, None) if self.left == 0 => return Ok(None),
                (None, Some(chunks)) if self.left == 0 && chunks.is_complete() => return Ok(None),
                (None, _) => return Err(wrong_size()),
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
            Some(checksum) => Some((checksum.algorithm, checksum.check(trailer)?)),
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
        self.left = self.left.checked_sub(data.len() as u64).ok_or_else(wrong_size)?;
        self.md5.update(&data);
        if let Some((hash, _)) = &mut self.sha256 {
            hash.update(&data);
        }
        if let Some(checksum) = &mut self.checksum {
            checksum.update(&data);
        }
        Ok(data)
    }

    async fn next_frame(&mut self) -> Result<Option<Bytes>, S3Error> {
        loop {
            let frame = poll_fn(|cx| Pin::new(&mut self.incoming).poll_frame(cx));
            let too_slow =
                |_| S3Error::new(Code::RequestTimeout, "The body of the request did not come in time.");
            match compio::time::timeout(PATIENCE, frame).await.map_err(too_slow)? {
                None => return Ok(None),
                Some(Err(_)) => return Err(wrong_size()),
                // Trailers of HTTP mean nothing
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data));
                    }
                }
            }
        }
    }
}

fn wrong_size() -> S3Error {
    S3Error::new(Code::IncompleteBody, "The body has another size than the request says.")
}
