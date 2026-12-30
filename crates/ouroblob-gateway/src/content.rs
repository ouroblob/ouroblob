use std::fmt;

use sha2::Digest;
use sha2::Sha256;

use crate::encoding::hex;
use crate::encoding::unhex;
use crate::s3_error::S3Error;
use crate::signature::Signer;

/// What a signature says about the body of a request.
#[derive(Debug)]
pub(crate) enum Content {
    /// Nothing.
    Unsigned,
    /// Its hash.
    Hash([u8; 32]),
    /// It is in chunks, maybe with trailers. If the client signs them, this checks it.
    Chunks { signer: Option<ChunkSigner>, trailers: bool },
}

impl Content {
    pub(crate) const UNSIGNED: &str = "UNSIGNED-PAYLOAD";

    /// Reads what the `x-amz-content-sha256` header says.
    pub(crate) fn parse(text: &str, signer: ChunkSigner) -> Result<Self, S3Error> {
        match text {
            Self::UNSIGNED => Ok(Self::Unsigned),
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Ok(Self::Chunks { signer: None, trailers: true }),
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" => {
                Ok(Self::Chunks { signer: Some(signer), trailers: false })
            }
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => {
                Ok(Self::Chunks { signer: Some(signer), trailers: true })
            }
            _ => unhex(text).map(Self::Hash).ok_or_else(Self::wrong),
        }
    }

    /// The error when the header can't be read.
    pub(crate) fn wrong() -> S3Error {
        S3Error::invalid_argument(
            "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, STREAMING-UNSIGNED-PAYLOAD-TRAILER, \
             STREAMING-AWS4-HMAC-SHA256-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER or a SHA-256.",
        )
    }
}

/// Checks the signatures of chunks. Each covers the one before.
pub(crate) struct ChunkSigner {
    signer: Signer,
    previous: String,
}

impl ChunkSigner {
    /// `signature` is that of the request.
    pub(crate) fn new(signer: Signer, signature: &str) -> Self {
        Self { signer, previous: signature.to_owned() }
    }

    /// Whether a chunk whose data has this hash comes next.
    pub(crate) fn verify_chunk(&mut self, hash: Sha256, signature: &str) -> bool {
        let empty = hex(Sha256::digest(""));
        self.verify("AWS4-HMAC-SHA256-PAYLOAD", &format!("{empty}\n{}", hex(hash.finalize())), signature)
    }

    /// Whether these trailers come next, each written as `name:value` and a line feed.
    pub(crate) fn verify_trailers(&mut self, trailers: &str, signature: &str) -> bool {
        self.verify("AWS4-HMAC-SHA256-TRAILER", &hex(Sha256::digest(trailers)), signature)
    }

    fn verify(&mut self, kind: &str, text: &str, signature: &str) -> bool {
        let is_right = self.signer.verify(kind, &format!("{}\n{text}", self.previous), signature);
        signature.clone_into(&mut self.previous);
        is_right
    }
}

impl fmt::Debug for ChunkSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkSigner").finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "tests/content.rs"]
mod tests;
