//! An Oxia server for tests, in a container. Only tests may depend on it.

mod cluster;
mod disk_server;
mod secured;
mod server;

pub use cluster::OxiaCluster;
pub use disk_server::DiskServer;
pub use secured::Secured;
pub use secured::secured;
pub use server::UsersServer;
pub use server::address;
pub use server::forgetful_address;
pub use server::natural_address;
pub use server::two_users_addresses;
pub use server::users_address;
