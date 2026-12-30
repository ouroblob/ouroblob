//! An S3 server with one bucket in memory, which fails as a test tells it. It also runs in a
//! simulation. Only tests may depend on it.

mod server;

pub use server::Asked;
pub use server::Fault;
pub use server::TestBucket;
