use bytes::Bytes;
use sha2::Digest;
use sha2::Sha256;

use crate::content::ChunkSigner;
use crate::s3_error::Code;
use crate::s3_error::S3Error;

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
                return Err(malformed());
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
                State::Data(_) | State::DataEnd | State::End => return Err(malformed()),
            };
        }
    }

    /// Returns the next line without its end, or nothing if that is still to come.
    fn next_line(&mut self) -> Result<Option<String>, S3Error> {
        while let Some(feed) = self.input.iter().position(|byte| *byte == b'\n') {
            self.extend_line(feed + 1)?;
            if self.line.ends_with(b"\r\n") {
                let line = String::from_utf8(std::mem::take(&mut self.line)).map_err(|_| malformed())?;
                // Some clients end a trailer with one more line feed
                return Ok(Some(line.trim_end_matches(['\r', '\n']).to_owned()));
            }
        }
        self.extend_line(self.input.len())?;
        Ok(None)
    }

    fn extend_line(&mut self, length: usize) -> Result<(), S3Error> {
        if self.line.len() + length > MAX_LINE {
            return Err(malformed());
        }
        self.line.extend_from_slice(&self.input.split_to(length));
        Ok(())
    }

    fn start_chunk(&mut self, line: &str) -> Result<State, S3Error> {
        let (size, extension) = line.split_once(';').unwrap_or((line, ""));
        let size = u64::from_str_radix(size, 16).map_err(|_| malformed())?;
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

fn malformed() -> S3Error {
    S3Error::new(Code::IncompleteBody, "The body is not encoded as aws-chunked, or its size is wrong.")
}

fn wrong_signature() -> S3Error {
    S3Error::new(Code::SignatureDoesNotMatch, "The signature of a chunk or of the trailers does not match.")
}

#[cfg(test)]
#[path = "tests/chunks.rs"]
mod tests;
