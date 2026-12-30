//! What people do with S3, by the AWS command line in a container. Only tests may
//! depend on it.

mod aws;
mod scenarios;

pub use aws::ACCESS_KEY;
pub use aws::Aws;
pub use aws::SECRET_KEY;
pub use scenarios::files;
pub use scenarios::presigned_urls;
pub use scenarios::requests;
