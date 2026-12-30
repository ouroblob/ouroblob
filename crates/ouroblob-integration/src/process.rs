use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

/// Runs a process until it is done, or until `dead` says that it has ended, such
/// as by a power cut. Then it does nothing more, and this returns `None`.
pub async fn until_dead<T>(process: impl Future<Output = T>, dead: impl Fn() -> bool) -> Option<T> {
    let mut process = pin!(process);
    poll_fn(|context| {
        // It must not go on with the error that a power cut has left
        if dead() {
            return Poll::Ready(None);
        }
        let polled = process.as_mut().poll(context);
        if dead() { Poll::Ready(None) } else { polled.map(Some) }
    })
    .await
}

#[cfg(test)]
#[path = "tests/process.rs"]
mod tests;
