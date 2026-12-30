//! What the simulated tests of ouroblob in `tests/` share: `just sim-test`.

#[cfg(compio_sim)]
mod archive_scene;
#[cfg(compio_sim)]
mod content;
#[cfg(compio_sim)]
mod faulty_meta;
#[cfg(compio_sim)]
mod gateways;
#[cfg(compio_sim)]
mod lossy_store;
#[cfg(compio_sim)]
mod node;
#[cfg(compio_sim)]
mod node_process;
#[cfg(compio_sim)]
mod object_scene;
#[cfg(compio_sim)]
mod process;
#[cfg(compio_sim)]
mod remote_meta;
#[cfg(compio_sim)]
mod scene;
#[cfg(compio_sim)]
mod scene_check;
#[cfg(compio_sim)]
mod scene_disk;
#[cfg(compio_sim)]
mod scene_writer;
#[cfg(compio_sim)]
mod server_process;
#[cfg(compio_sim)]
mod storage_node;
#[cfg(compio_sim)]
mod synced;

#[cfg(compio_sim)]
pub use archive_scene::ArchiveScene;
#[cfg(compio_sim)]
pub use content::Content;
#[cfg(compio_sim)]
pub use faulty_meta::FaultyMeta;
#[cfg(compio_sim)]
pub use gateways::GatewayClients;
#[cfg(compio_sim)]
pub use gateways::GatewayProcess;
#[cfg(compio_sim)]
pub use lossy_store::LossyStore;
#[cfg(compio_sim)]
pub use lossy_store::StoreFaults;
#[cfg(compio_sim)]
pub use node::node_options;
#[cfg(compio_sim)]
pub use node::plug;
#[cfg(compio_sim)]
pub use node::plug_unknown;
#[cfg(compio_sim)]
pub use node::unplug;
#[cfg(compio_sim)]
pub use node_process::NodeProcess;
#[cfg(compio_sim)]
pub use object_scene::BUCKET;
#[cfg(compio_sim)]
pub use object_scene::ObjectScene;
#[cfg(compio_sim)]
pub use process::until_dead;
#[cfg(compio_sim)]
pub use remote_meta::RemoteMeta;
#[cfg(compio_sim)]
pub use scene::Scene;
#[cfg(compio_sim)]
pub use scene_disk::SceneDisk;
#[cfg(compio_sim)]
pub use server_process::ServerProcess;
#[cfg(compio_sim)]
pub use storage_node::StorageNode;
#[cfg(compio_sim)]
pub use storage_node::trust;
#[cfg(compio_sim)]
pub use synced::Synced;
