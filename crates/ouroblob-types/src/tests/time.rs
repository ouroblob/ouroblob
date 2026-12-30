use super::*;

const HOUR: Duration = Duration::from_secs(60 * 60);

#[test]
fn test_the_clock_that_has_gone_on_counts() {
    let now = Stopwatch::start();
    assert!(now.elapsed() < HOUR);
    assert!(Stopwatch::started_before(HOUR).elapsed() >= HOUR);
    // The clock was set back in the meantime
    let set_back = Stopwatch { started_at: now.started_at + HOUR, ..now };
    assert!(set_back.elapsed() < HOUR);
    let Some(started) = now.started.checked_sub(HOUR) else { return };
    assert!(Stopwatch { started, ..set_back }.elapsed() >= HOUR);
}
