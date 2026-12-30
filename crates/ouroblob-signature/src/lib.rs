//! Signatures of version 4, which S3 requests have: for the gateway, which checks them,
//! and for those who send requests to another server.

mod encoding;
mod signature;

pub use encoding::Query;
pub use encoding::basic;
pub use encoding::decode_path;
pub use encoding::encode_path;
pub use encoding::encode_query;
pub use encoding::hex;
pub use encoding::parse_basic;
pub use encoding::unhex;
pub use signature::ALGORITHM;
pub use signature::SIGNATURE_PARAMETER;
pub use signature::Signer;
pub use signature::hash_request;
