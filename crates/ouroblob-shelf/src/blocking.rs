use compio::runtime::ResumeUnwind;

/// Runs `work` on another thread, for what compio has no async way to do.
pub(crate) async fn run<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    compio::runtime::spawn_blocking(work).await.resume_unwind().expect("nobody cancels it")
}
