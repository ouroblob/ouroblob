use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::machine;
use compio_sim::process;
use compio_sim::process::Process;
use ouroblob_meta::MemoryMeta;
use ouroblob_node::Ctl;
use ouroblob_node::Error;
use ouroblob_node::NodeOptions;

use crate::RemoteMeta;

/// A node in a process of its own, which can be killed at any time, and started
/// again.
#[derive(Clone, Debug)]
pub struct NodeProcess {
    process: Process,
    state: Rc<RefCell<State>>,
}

#[derive(Debug, Default)]
struct State {
    /// The connection to the store of the last process.
    session: Option<MemoryMeta>,
    ctl: Option<Rc<Ctl<RemoteMeta>>>,
    stopped: Option<Error>,
}

impl NodeProcess {
    /// Starts it on the machine of the caller. Until the node starts, it is tried
    /// again every second. Then it runs next to `work`, until it has to stop.
    pub fn spawn<W: Future<Output = ()> + 'static>(
        connect: impl Fn() -> (MemoryMeta, RemoteMeta) + 'static,
        options: NodeOptions,
        work: impl Fn(Rc<Ctl<RemoteMeta>>) -> W + 'static,
    ) -> Self {
        let state = Rc::<RefCell<State>>::default();
        let (shared, work) = (state.clone(), Rc::new(work));
        let main = move || {
            let (session, meta) = connect();
            *shared.borrow_mut() = State { session: Some(session), ..State::default() };
            let (state, options, work) = (shared.clone(), options.clone(), work.clone());
            async move {
                let ctl = loop {
                    match Ctl::start(meta.clone(), options.clone()).await {
                        Ok(ctl) => break Rc::new(ctl),
                        Err(_) => sleep(Duration::from_secs(1)).await,
                    }
                };
                state.borrow_mut().ctl = Some(ctl.clone());
                compio::runtime::spawn(work(ctl.clone())).detach();
                let error = ctl.run().await;
                state.borrow_mut().stopped = Some(error);
                process::kill(process::current().expect("it is one"));
            }
        };
        let machine = machine::current().expect("the caller runs on one");
        Self { process: process::spawn_on(machine, "node", main), state }
    }

    /// Returns what controls its shelves, once it has started.
    pub fn ctl(&self) -> Option<Rc<Ctl<RemoteMeta>>> {
        self.state.borrow().ctl.clone().filter(|_| process::is_alive(self.process))
    }

    /// Returns why it has stopped, if it did so on its own, just once.
    pub fn take_stopped(&self) -> Option<Error> {
        self.state.borrow_mut().stopped.take()
    }

    /// Drops all it has claimed, as the store does if it doesn't hear from it.
    pub fn end_session(&self) {
        self.state.borrow().session.as_ref().expect("it was started").end_session();
    }

    /// Ends the process. Returns its session, which stays until the test ends it.
    ///
    /// # Panics
    ///
    /// When it was never started.
    pub fn kill(&self) -> MemoryMeta {
        process::kill(self.process);
        let mut state = self.state.borrow_mut();
        state.stopped = None;
        state.session.clone().expect("it was started")
    }

    /// Starts the next process, with a session of its own.
    pub fn restart(&self) {
        process::restart(self.process);
    }
}
