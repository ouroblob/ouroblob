use std::fs;
use std::io;
use std::mem;
use std::pin::pin;

use compio::signal::unix::signal;
use futures_util::FutureExt;
use futures_util::future::pending;
use futures_util::future::select;
use rustix::process::Signal;

use crate::error::Error;

/// Waits for SIGTERM, SIGINT or SIGHUP. After that, another SIGTERM or SIGINT ends
/// the program at once.
pub(crate) async fn stop_signal() -> Result<(), Error> {
    let terminate = pin!(signal(Signal::TERM.as_raw()));
    let interrupt = pin!(signal(Signal::INT.as_raw()));
    let either = pin!(async { select(terminate, interrupt).await.factor_first().0 });
    let (received, _) = select(either, pin!(hangup())).await.factor_first();
    received.map_err(Error::Signal)?;
    tracing::info!("stop, as a signal says");
    Ok(())
}

/// Waits for SIGHUP, such as when the terminal is closed.
async fn hangup() -> io::Result<()> {
    if ignores_hangup() {
        return pending().await;
    }
    // It can come more than once, and must not end the program while that stops.
    // This listener is never dropped, so the signal never does what it does by default
    let mut forever = Box::pin(signal(Signal::HUP.as_raw()));
    let _ = forever.as_mut().now_or_never();
    mem::forget(forever);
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
