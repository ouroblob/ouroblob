use std::cell::Cell;
use std::cell::RefCell;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::machine;
use compio_sim::machine::Machine;
use compio_sim::process;
use compio_sim::process::Process;
use futures_channel::oneshot;
use futures_util::future::select;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use crate::node_options;
use crate::plug;

const PORT: u16 = 7000;
/// Where it is reached by the compactor, and by readers when others are gone.
const INTERNAL_PORT: u16 = 7001;
/// How many disks each node has.
const DISKS: u64 = 2;
/// The number of data slots of a node.
const SLOTS: NonZeroUsize = NonZeroUsize::new(2).expect("not zero");

/// A node that serves its shelves to clients, on a machine of its own.
#[derive(Debug)]
pub struct StorageNode {
    id: NodeId,
    machine: Machine,
    process: Process,
    store: MemoryStore,
    /// The connection to the store of the process that was started last.
    session: Rc<RefCell<Option<MemoryMeta>>>,
}

impl StorageNode {
    /// Starts a node with empty disks. It is ready a moment later. It has each chunk on disk
    /// before it confirms it if `sync` says so.
    pub fn start(store: &MemoryStore, id: u64, zone: &str, sync: bool) -> Self {
        let machine = machine::add(format!("node{id}"), machine::add_datacenter());
        let options = NodeOptions {
            zone: zone.to_owned(),
            data_address: SocketAddr::new(machine.ip(), PORT).to_string(),
            replica_address: SocketAddr::new(machine.ip(), INTERNAL_PORT).to_string(),
            ..node_options(id)
        };
        let session = Rc::<RefCell<Option<MemoryMeta>>>::default();
        let (shared, connect) = (session.clone(), store.clone());
        let main = move || {
            let meta = connect.connect();
            let last = shared.borrow_mut().replace(meta.clone());
            run(last, meta, options.clone(), sync)
        };
        let process =
            process::Builder::new(format!("node{id}")).machine(machine).cores(SLOTS.get()).spawn(main);
        Self { id: NodeId::new(id), machine, process, store: store.clone(), session }
    }

    /// Returns its id.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Returns the machine that it runs on.
    pub fn machine(&self) -> Machine {
        self.machine
    }

    /// Tells whether it is ready to write chunks.
    pub fn is_ready(&self) -> bool {
        let stats = self.store.node_stats(self.id);
        process::is_alive(self.process) && stats.is_some_and(|stats| u64::from(stats.ssd.writable) == DISKS)
    }

    /// Ends the process, as a crash does. The cluster doesn't notice yet.
    pub fn kill(&self) {
        process::kill(self.process);
    }

    /// Turns the power off. What the disks have not synced can be lost.
    pub fn cut_power(&self) {
        machine::kill(self.machine);
    }

    /// Lets the cluster notice that the process has ended.
    pub fn end_session(&self) {
        self.session.borrow().iter().for_each(MemoryMeta::end_session);
    }

    /// Writes all that the system still has in memory to the disks, as it does after half a
    /// minute.
    pub async fn write_back(&self) {
        let (done, wait) = oneshot::channel();
        let once = Cell::new(Some(done));
        let main = move || {
            let done = once.take();
            async move {
                for disk in 1..=DISKS {
                    let volumes = compio::fs::read_dir(format!("/ouroblob/disk{disk}/volumes")).await;
                    for volume in volumes.expect("lists them") {
                        let file = compio::fs::File::open(volume.path()).await.expect("nobody deletes it");
                        file.sync_data().await.expect("the disk works");
                    }
                }
                let _ = done.map(|done| done.send(()));
            }
        };
        process::spawn_on(self.machine, "system", main);
        wait.await.expect("the machine runs");
    }

    /// Starts it again, after a crash or a power cut.
    pub fn restart(&self) {
        if machine::is_up(self.machine) {
            process::restart(self.process);
        } else {
            machine::reboot(self.machine);
        }
    }
}

/// Runs a node. If anything fails that it needs to start, it tries again.
async fn run(last: Option<MemoryMeta>, meta: MemoryMeta, options: NodeOptions, sync: bool) {
    let listen = SocketAddr::new([0, 0, 0, 0].into(), PORT);
    let internal_listen = Some(SocketAddr::new([0, 0, 0, 0].into(), INTERNAL_PORT));
    loop {
        last.iter().for_each(MemoryMeta::end_session);
        if plug_all(options.id.get()).await.is_ok()
            && let Ok(ctl) = Ctl::start(meta.clone(), options.clone()).await
            && let Ok(mut server) =
                Server::start(ServerOptions { listen, internal_listen, slots: SLOTS, sync }).await
        {
            select(pin!(ctl.run()), pin!(server.run(&ctl))).await;
        }
        meta.end_session();
        sleep(Duration::from_secs(1)).await;
    }
}

async fn plug_all(node: u64) -> std::io::Result<()> {
    for disk in 1..=DISKS {
        plug(&format!("/ouroblob/disk{disk}"), (node * 100 + disk).into(), Disk::Ssd).await?;
    }
    Ok(())
}
