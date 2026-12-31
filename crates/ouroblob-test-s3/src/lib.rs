//! What people do with S3, by the AWS command line in a container. Only tests may
//! depend on it.

mod aws;
mod clients;
mod day;
mod more_scenarios;
mod scenarios;

pub use aws::ACCESS_KEY;
pub use aws::Aws;
pub use aws::SECRET_KEY;
pub use clients::PASSING;
pub use clients::Response;
pub use clients::S3Clients;
pub use clients::variable;
pub use day::Day;
pub use day::DayNumbers;
pub use day::DayOptions;
pub use more_scenarios::checksums;
pub use more_scenarios::many_files;
pub use more_scenarios::tags_and_cors;
pub use more_scenarios::uploads;
pub use scenarios::files;
pub use scenarios::presigned_urls;
pub use scenarios::requests;
