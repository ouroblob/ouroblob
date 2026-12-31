//! Whether the clock of this machine is right, as far as that of Oxia tells.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;
use compio::time::timeout;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;
use ouroblob_metrics::Page;

/// How often to look.
const LOOK_EVERY: Duration = Duration::from_secs(60);
/// How long Oxia may take to say what its clock says.
const PATIENCE: Duration = Duration::from_secs(10);
/// How far it may be off. The nodes refuse those that are further away, and the time of each object
/// is that of the gateway that has stored it.
const MOST: Duration = Duration::from_secs(5 * 60);
/// For how long an answer counts. Oxia may be away, and nobody knows then.
const COUNTS_FOR: Duration = Duration::from_secs(5 * 60);

/// How far the clock of this machine is ahead of that of Oxia.
#[derive(Debug)]
pub(crate) struct OwnClock {
    /// In milliseconds, and when somebody has looked last.
    ahead: Mutex<Option<(i64, Instant)>>,
    is_watched: AtomicBool,
}

impl OwnClock {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { ahead: Mutex::default(), is_watched: AtomicBool::new(false) })
    }

    /// Looks now and then for as long as this thread works, unless another one does so already.
    pub(crate) fn watch(self: &Arc<Self>, cluster: impl Cluster + 'static) {
        if self.is_watched.swap(true, Relaxed) {
            return;
        }
        let this = self.clone();
        let look = async move {
            let mut was_wrong = false;
            loop {
                let (own_ms, asked) = (now_ms(), Instant::now());
                if let Ok(Ok(store_ms)) = timeout(PATIENCE, cluster.store_time()).await {
                    // It has said that at some time since it was asked
                    let own_ms = own_ms + asked.elapsed().as_millis() as u64 / 2;
                    let ahead_ms = own_ms as i64 - store_ms as i64;
                    *this.ahead.lock().unwrap_or_else(PoisonError::into_inner) =
                        Some((ahead_ms, Instant::now()));
                    let is_wrong = is_wrong(ahead_ms);
                    if is_wrong && !was_wrong {
                        let ahead_s = ahead_ms / 1000;
                        tracing::error!(
                            ahead_s,
                            "the clock of this machine and that of Oxia are apart: clients can be refused, and \
                             what is stored has a wrong time, by which lifecycle rules delete"
                        );
                    } else if was_wrong && !is_wrong {
                        tracing::info!("the clock of this machine is right again");
                    }
                    was_wrong = is_wrong;
                }
                sleep(LOOK_EVERY).await;
            }
        };
        spawn(look).detach();
    }

    /// Writes how far it is off, if that is known now.
    pub(crate) fn metrics(&self, page: &mut Page) {
        let last = *self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((ahead_ms, _)) = last.filter(|(_, at)| at.elapsed() < COUNTS_FOR) {
            let help = "How far the clock of this machine is ahead of that of Oxia.";
            page.gauge("ouroblob_clock_ahead_seconds", help, [(String::new(), ahead_ms as f64 / 1e3)]);
        }
    }
}

fn is_wrong(ahead_ms: i64) -> bool {
    ahead_ms.unsigned_abs() > MOST.as_millis() as u64
}

#[cfg(test)]
#[path = "tests/own_clock.rs"]
mod tests;
