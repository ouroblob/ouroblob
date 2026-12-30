use futures_util::future::join_all;

use super::*;

#[compio_sim::test]
async fn test_as_much_is_read_as_is_allowed() {
    let rate = Rate::new(1000);
    let started = Instant::now();
    for _ in 0..10 {
        rate.take(500).await;
    }
    // The last one doesn't wait for its own bytes
    assert_eq!(started.elapsed().as_millis(), 4500);
    join_all((0..4).map(|_| rate.take(250))).await;
    assert_eq!(started.elapsed().as_millis(), 5750);
}

#[compio_sim::test]
async fn test_a_pause_saves_nothing_up() {
    let rate = Rate::new(1000);
    compio::time::sleep(Duration::from_secs(100)).await;
    let started = Instant::now();
    rate.take(5000).await;
    assert_eq!(started.elapsed().as_millis(), 0);
    rate.take(1).await;
    assert_eq!(started.elapsed().as_millis(), 5000);
}
