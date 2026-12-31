use ouroblob_meta::MemoryStore;

use super::*;

#[compio::test]
async fn test_it_shows_how_far_the_clock_is_off() {
    for (off_s, is_off) in [(0_i64, false), (299, false), (-3600, true), (3600, true)] {
        let store = MemoryStore::new();
        store.set_clock_off(-off_s * 1000);
        let clock = OwnClock::new();
        let shown = || {
            let mut page = Page::default();
            clock.metrics(&mut page);
            let text = page.into_text();
            text.lines()
                .find_map(|line| line.strip_prefix("ouroblob_clock_ahead_seconds ")?.parse::<f64>().ok())
        };
        assert_eq!(shown(), None, "nobody has looked yet");
        clock.watch(store.connect());
        // Only one looks
        clock.watch(MemoryStore::new().connect());
        sleep(Duration::from_millis(50)).await;
        let ahead_s = shown().expect("somebody has looked");
        assert!((ahead_s - off_s as f64).abs() < 1.0, "{ahead_s} instead of {off_s}");
        assert_eq!(is_wrong((ahead_s * 1000.0) as i64), is_off);
        if let Some(long_ago) = Instant::now().checked_sub(COUNTS_FOR) {
            clock.ahead.lock().expect("nobody panics").as_mut().expect("somebody has looked").1 = long_ago;
            assert_eq!(shown(), None, "nobody knows any more");
        }
    }
}
