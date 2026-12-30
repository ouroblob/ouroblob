use std::cell::RefCell;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::machine;
use compio_sim::machine::Machine;
use compio_sim::process::Builder;
use compio_sim::process::Process;
use futures_channel::oneshot;
use futures_util::future::select;
use grpc_compio::client::Channel;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_node::Ctl;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Trust;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use crate::node_options;
use crate::plug;

const PORT: u16 = 7000;
const SLOTS: usize = 2;

/// A node that serves clients, on a machine of its own.
#[derive(Clone, Debug)]
pub struct ServerProcess {
    process: Process,
    state: Rc<RefCell<State>>,
}

/// What the last start has left.
#[derive(Debug, Default)]
struct State {
    session: Option<MemoryMeta>,
    ctl: Option<Rc<Ctl<MemoryMeta>>>,
    stop: Option<oneshot::Sender<()>>,
}

impl ServerProcess {
    /// Starts it with solid state disks at `/ouroblob/disk1` and so on. It syncs each chunk.
    pub fn spawn(store: MemoryStore, disks: u32) -> Self {
        Self::spawn_with(store, disks, true)
    }

    /// Like [`spawn`](Self::spawn), but says whether it syncs each chunk.
    pub fn spawn_with(store: MemoryStore, disks: u32, sync: bool) -> Self {
        let state = Rc::<RefCell<State>>::default();
        let shared = state.clone();
        let main = move || {
            // The session of the last process has ended with it
            if let Some(session) = shared.take().session {
                session.end_session();
            }
            run(store.connect(), disks, sync, shared.clone())
        };
        Self { process: Builder::new("node").cores(SLOTS).spawn(main), state }
    }

    /// Returns the machine it runs on.
    pub fn machine(&self) -> Machine {
        self.process.machine()
    }

    /// Returns what controls its shelves, once it serves.
    pub fn ctl(&self) -> Option<Rc<Ctl<MemoryMeta>>> {
        self.state.borrow().ctl.clone()
    }

    /// Waits until it serves, and connects a client.
    pub async fn client(&self) -> OuroblobClient<Channel> {
        let address = format!("http://{}:{PORT}", self.machine().ip());
        loop {
            if let Ok(client) = OuroblobClient::connect(address.clone()).await {
                return client;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Runs something else on its machine, such as what a person does with the disks.
    ///
    /// # Panics
    ///
    /// When the power is cut in the meantime.
    pub async fn beside<T: 'static>(&self, work: impl Future<Output = T> + 'static) -> T {
        let (done, result) = oneshot::channel();
        let once = RefCell::new(Some((done, work)));
        let main = move || {
            let once = once.take();
            async move {
                if let Some((done, work)) = once {
                    // The caller may be gone
                    let _ = done.send(work.await);
                }
            }
        };
        Builder::new("beside").machine(self.machine()).spawn(main);
        result.await.expect("the machine runs")
    }

    /// Ends the process, as a crash does, and starts it again.
    pub fn kill(&self) {
        compio_sim::process::restart(self.process);
    }

    /// Cuts the power of the machine, and starts it again.
    pub fn cut_power(&self) {
        machine::reboot(self.machine());
    }

    /// Stops it like a signal, and returns once it has let go of everything.
    ///
    /// # Panics
    ///
    /// When it doesn't serve.
    pub async fn stop(&self) {
        self.state.borrow_mut().stop.take().expect("it serves").send(()).expect("it runs");
        while self.ctl().is_some() {
            sleep(Duration::from_millis(1)).await;
        }
    }
}

async fn run(meta: MemoryMeta, disks: u32, sync: bool, state: Rc<RefCell<State>>) {
    for number in 1..=disks {
        plug(&format!("/ouroblob/disk{number}"), number.into(), Disk::Ssd).await.expect("the disk works");
    }
    let ctl = Rc::new(Ctl::start(meta.clone(), node_options(1)).await.expect("starts"));
    let listen = ([0, 0, 0, 0], PORT).into();
    let slots = SLOTS.try_into().expect("isn't zero");
    let mut server = Server::start(
        ServerOptions { listen, slots, internal_listen: None, sync, max_waiting: 64 << 20 },
        NodeId::new(1),
        Trust::default(),
    )
    .await
    .expect("starts");
    let (stop, stopped) = oneshot::channel();
    *state.borrow_mut() = State { session: Some(meta), ctl: Some(ctl.clone()), stop: Some(stop) };
    select(select(pin!(ctl.run()), pin!(server.run(&ctl))), stopped).await;
    server.stop(&ctl).await.expect("no slot has failed");
    ctl.stop().await.expect("the store works");
    state.borrow_mut().ctl = None;
}
