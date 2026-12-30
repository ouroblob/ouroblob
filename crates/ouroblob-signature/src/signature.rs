use hmac::Hmac;
use hmac::Mac;
use hyper::HeaderMap;
use hyper::Method;
use sha2::Digest;
use sha2::Sha256;

use crate::Query;
use crate::encode_path;
use crate::encode_query;
use crate::hex;
use crate::unhex;

/// What all signatures and their keys start with.
pub const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The query parameter that has the signature, and so isn't signed.
pub const SIGNATURE_PARAMETER: &str = "X-Amz-Signature";

/// Checks signatures of version 4: those of one key, at one time.
#[derive(Clone)]
pub struct Signer {
    key: Hmac<Sha256>,
    /// What the text to sign has after its kind: the time and the scope.
    context: String,
}

impl Signer {
    /// `time` is such as `20130524T000000Z`.
    pub fn new(secret_key: &str, time: &str, region: &str) -> Self {
        let date = time.split('T').next().unwrap_or_default();
        let mac = |key: &[u8]| Hmac::<Sha256>::new_from_slice(key).expect("a key can have any length");
        let mut key = mac(format!("AWS4{secret_key}").as_bytes());
        for text in [date, region, "s3", "aws4_request"] {
            key.update(text.as_bytes());
            key = mac(&key.finalize().into_bytes());
        }
        Self { key, context: format!("{time}\n{date}/{region}/s3/aws4_request") }
    }

    fn mac(&self, kind: &str, text: &str) -> Hmac<Sha256> {
        self.key.clone().chain_update(format!("{kind}\n{}\n{text}", self.context))
    }

    /// Signs a text of that kind.
    pub fn sign(&self, kind: &str, text: &str) -> String {
        hex(self.mac(kind, text).finalize().into_bytes())
    }

    /// Whether `signature` is right for a text of that kind. How long it takes doesn't
    /// tell how much of it is right.
    pub fn verify(&self, kind: &str, text: &str, signature: &str) -> bool {
        unhex::<32>(signature).is_some_and(|signature| self.mac(kind, text).verify_slice(&signature).is_ok())
    }
}

/// Returns the hash of what a client signs of a request. `path` and `query` are
/// decoded, and `content` is what the client says about the body.
pub fn hash_request(
    method: &Method,
    path: &str,
    query: &Query,
    headers: &HeaderMap,
    signed_headers: &[&str],
    content: &str,
) -> String {
    let mut pairs: Vec<_> = (query.iter().filter(|(name, _)| *name != SIGNATURE_PARAMETER))
        .map(|(name, value)| (encode_query(name), encode_query(value)))
        .collect();
    pairs.sort();
    let pairs: Vec<_> = pairs.into_iter().map(|(name, value)| format!("{name}={value}")).collect();
    let mut hash = Sha256::new();
    hash.update(format!("{method}\n{}\n{}\n", encode_path(path), pairs.join("&")));
    for name in signed_headers {
        hash.update(format!("{name}:"));
        for (index, value) in headers.get_all(*name).iter().enumerate() {
            hash.update(if index > 0 { "," } else { "" });
            // Without spaces at the start and the end, and with one instead of several
            let words = value.as_bytes().split(|byte| *byte == b' ').filter(|word| !word.is_empty());
            hash.update(words.collect::<Vec<_>>().join(&b' '));
        }
        hash.update("\n");
    }
    hash.update(format!("\n{}\n{content}", signed_headers.join(";")));
    hex(hash.finalize())
}

#[cfg(test)]
#[path = "tests/signature.rs"]
mod tests;
