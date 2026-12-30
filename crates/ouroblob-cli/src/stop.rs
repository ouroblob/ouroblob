use std::fs;
use std::io;
use std::mem;
use std::pin::pin;
use std::sync::Once;

use compio::signal::unix::signal;
use futures_util::FutureExt;
use futures_util::future::Fuse;
use futures_util::future::LocalBoxFuture;
use futures_util::future::pending;
use futures_util::future::select;
use rustix::process::Signal;
use rustix::termios::isatty;

use crate::error::Error;

/// Waits for SIGTERM or SIGINT, or until the terminal is closed. After that, another SIGTERM
/// or SIGINT ends the program at once.
pub(crate) async fn stop_signal() -> Result<(), Error> {
    let terminals = || [isatty(io::stdin()), isatty(io::stdout()), isatty(io::stderr())];
    let had = terminals();
    let mut hangups = Hangups::new();
    let closed = pin!(async {
        loop {
            hangups.next().await?;
            // One that is closed is none any more. Others who send this mean something else
            if had.iter().zip(terminals()).any(|(had, has)| *had && !has) {
                return Ok(());
            }
        }
    });
    let terminate = pin!(signal(Signal::TERM.as_raw()));
    let interrupt = pin!(signal(Signal::INT.as_raw()));
    let either = pin!(async { select(terminate, interrupt).await.factor_first().0 });
    let (received, _) = select(either, closed).await.factor_first();
    received.map_err(Error::Signal)?;
    tracing::info!("stop, as a signal says");
    Ok(())
}

/// Hears each SIGHUP from the start. One comes when the terminal is closed, or from somebody who
/// has changed the config.
pub(crate) struct Hangups(Fuse<LocalBoxFuture<'static, io::Result<()>>>);

impl Hangups {
    pub(crate) fn new() -> Self {
        let mut next = hangup().boxed_local().fuse();
        // It hears nothing before this, and can only end at once if it never can
        let _ = (&mut next).now_or_never();
        Self(next)
    }

    /// Waits for the next one.
    pub(crate) async fn next(&mut self) -> io::Result<()> {
        (&mut self.0).await?;
        *self = Self::new();
        Ok(())
    }
}

async fn hangup() -> io::Result<()> {
    if ignores_hangup() {
        return pending().await;
    }
    // It can come more than once, and must not end the program while that stops.
    // This listener is never dropped, so the signal never does what it does by default
    static FOREVER: Once = Once::new();
    FOREVER.call_once(|| {
        let mut forever = Box::pin(signal(Signal::HUP.as_raw()));
        let _ = forever.as_mut().now_or_never();
        mem::forget(forever);
    });
    signal(Signal::HUP.as_raw()).await
}

/// Whether the program was started to go on after a SIGHUP, as with `nohup`.
#[allow(
    clippy::disallowed_methods,
    reason = "the kernel has this in memory, and one could come before an answer"
)]
fn ignores_hangup() -> bool {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let ignored = status.lines().find_map(|line| line.strip_prefix("SigIgn:"));
    // A bit for each signal, from 1 on
    let ignored = ignored.and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
    ignored.is_some_and(|mask| mask >> (Signal::HUP.as_raw() - 1) & 1 == 1)
}
