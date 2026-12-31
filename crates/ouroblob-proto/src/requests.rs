use bytes::Buf;
use bytes::BufMut;
use prost::DecodeError;
use prost::Message;
use prost::encoding::DecodeContext;
use prost::encoding::WireType;
use prost::encoding::message;
use prost::encoding::skip_field;

use crate::MAX_REQUESTS;
use crate::Request;

/// What a client sends at once: see `Requests` in `proto/ouroblob.proto`.
///
/// It is written by hand, as an empty request takes two bytes in a message, but a hundred in
/// memory. So it never keeps more than [`MAX_REQUESTS`] and one.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Requests {
    /// The requests, in order. If there are more than [`MAX_REQUESTS`], some are missing.
    pub requests: Vec<Request>,
}

impl Message for Requests {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        message::encode_repeated(1, &self.requests, buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if tag == 1 && self.requests.len() <= MAX_REQUESTS {
            message::merge_repeated(wire_type, &mut self.requests, buf, ctx)
        } else {
            skip_field(wire_type, tag, buf, ctx)
        }
    }

    fn encoded_len(&self) -> usize {
        message::encoded_len_repeated(1, &self.requests)
    }

    fn clear(&mut self) {
        self.requests.clear();
    }
}

#[cfg(test)]
#[path = "tests/requests.rs"]
mod tests;
