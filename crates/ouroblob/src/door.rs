use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use futures_channel::oneshot;

/// The most bytes that one thread has on their way to the nodes in large chunks.
const MAX_WINDOW: u64 = 64 << 20;
/// The most that it has in small ones, which never wait for the large ones.
const MAX_SMALL_WINDOW: u64 = 8 << 20;
/// If chunks take longer than this, more of them at once only wait longer.
const SLOW: Duration = Duration::from_secs(2);

/// Lets chunks go to the nodes in the order they come, and only so many at once. The rest
/// waits here, where it costs the nodes nothing, and so do the clients that send it.
///
/// How many it lets in follows from how long they take, as many gateways share the nodes,
/// and none knows of the others.
#[derive(Debug)]
pub(crate) struct Door {
    /// How many bytes may be inside. A single chunk always may.
    window: Cell<u64>,
    max_window: u64,
    inside: Cell<u64>,
    /// When the window was made smaller.
    shrunk: Cell<Option<Instant>>,
    // Never borrowed while something is dropped
    queue: RefCell<VecDeque<(u64, oneshot::Sender<Pass>)>>,
}

impl Door {
    /// Returns the one for small chunks, and the one for the others.
    pub(crate) fn pair() -> [Rc<Self>; 2] {
        [MAX_SMALL_WINDOW, MAX_WINDOW].map(Self::new).map(Rc::new)
    }

    fn new(max_window: u64) -> Self {
        Self {
            window: Cell::new(max_window),
            max_window,
            inside: Cell::default(),
            shrunk: Cell::default(),
            queue: RefCell::default(),
        }
    }

    /// Waits until there is room for so many bytes. Whoever stops waiting loses its turn.
    pub(crate) async fn enter(self: &Rc<Self>, bytes: u64) -> Pass {
        let (sender, turn) = oneshot::channel();
        self.queue.borrow_mut().push_back((bytes, sender));
        self.let_in();
        turn.await.expect("the queue is as old as the door")
    }

    fn let_in(self: &Rc<Self>) {
        loop {
            let has_room = |(bytes, turn): &mut (u64, oneshot::Sender<Pass>)| {
                let inside = self.inside.get();
                turn.is_canceled() || inside == 0 || inside + *bytes <= self.window.get()
            };
            let next = self.queue.borrow_mut().pop_front_if(has_room);
            let Some((bytes, turn)) = next else { return };
            if !turn.is_canceled() {
                self.inside.update(|inside| inside + bytes);
                let since = Instant::now();
                _ = turn.send(Pass { door: self.clone(), bytes, since, is_stored: false });
            }
        }
    }
}

/// Allows some bytes to be on their way until it is dropped, which must be when enough
/// nodes have them, or when they never will.
#[derive(Debug)]
pub(crate) struct Pass {
    door: Rc<Door>,
    bytes: u64,
    since: Instant,
    is_stored: bool,
}

impl Pass {
    /// Ends it when enough nodes have the bytes, which says how fast they are.
    pub(crate) fn stored(mut self) {
        self.is_stored = true;
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        let Door { window, max_window, inside, shrunk, .. } = &*self.door;
        inside.update(|inside| inside - self.bytes);
        // One of the largest chunks, or as much of the small ones
        let step = max_window / 8;
        if self.since.elapsed() < SLOW {
            // By one step for each window that was fast. One that failed soon says nothing
            let more = if self.is_stored { self.bytes * step / window.get() } else { 0 };
            window.update(|window| (window + more).min(*max_window));
        } else if shrunk.get().is_none_or(|shrunk| shrunk <= self.since) {
            // Those that came in before say nothing about the smaller window
            window.update(|window| (window / 2).max(step));
            shrunk.set(Some(Instant::now()));
        }
        self.door.let_in();
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/door.rs"]
mod tests;
