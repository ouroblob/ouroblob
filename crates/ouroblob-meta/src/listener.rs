use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use ::oxia::Notification;
use ::oxia::OxiaClient;
use ::oxia::OxiaError;

use crate::cache::Cache;

/// How long to wait before it tries again to listen.
const RETRY_EVERY: Duration = Duration::from_secs(3);

/// Tells the cache about every change in Oxia, and keeps it off while it can't.
/// It ends once the client is closed.
///
/// The client doesn't tell when it loses a connection: it connects again and goes
/// on with the change after the last one, and until then nothing comes. It only
/// tells when Oxia has already deleted some of the changes in between. So it takes
/// the age limit of the cache to bound how old a record can be.
pub(crate) async fn listen(client: OxiaClient, cache: Rc<RefCell<Cache>>) {
    loop {
        match client.notifications().await {
            Ok(mut changes) => {
                cache.borrow_mut().turn_on();
                while let Some(change) = changes.recv().await {
                    apply(&mut cache.borrow_mut(), &change);
                }
                cache.borrow_mut().turn_off();
            }
            Err(OxiaError::Closed) => return,
            Err(_) => {}
        }
        compio::time::sleep(RETRY_EVERY).await;
    }
}

fn apply(cache: &mut Cache, change: &Notification) {
    match change {
        Notification::KeyCreated { key, .. }
        | Notification::KeyModified { key, .. }
        | Notification::KeyDeleted { key } => cache.forget(key),
        // Many at once, or some that nobody knows of
        _ => cache.clear(),
    }
}

#[cfg(test)]
#[path = "tests/listener.rs"]
mod tests;
