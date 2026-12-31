use compio::time::sleep;

use super::*;

const NODE: NodeId = NodeId::new(1);

#[compio_sim::test]
async fn test_a_node_that_fails_is_left_alone_for_longer_and_longer() {
    let health = Health::default();
    let is_good = || health.is_good(NODE, Purpose::Read);
    health.note(NODE, Purpose::Read, Outcome::Failed);
    assert!(is_good(), "it may be bad luck");
    health.note(NODE, Purpose::Read, Outcome::Failed);
    for minutes in [1, 2, 4, 8, 16, 16] {
        // Those that come late don't count
        health.note(NODE, Purpose::Read, Outcome::Failed);
        sleep(FIRST_WAIT * minutes - Duration::from_secs(1)).await;
        assert!(!is_good(), "{minutes}");
        sleep(Duration::from_secs(1)).await;
        assert!(is_good(), "{minutes}");
        health.note(NODE, Purpose::Read, Outcome::Failed);
    }
    health.note(NODE, Purpose::Read, Outcome::Works);
    assert!(is_good());
}

#[compio_sim::test]
async fn test_a_node_that_can_not_write_may_still_read_and_delete() {
    let health = Health::default();
    health.note(NODE, Purpose::Write, Outcome::Costly);
    health.note(NODE, Purpose::Read, Outcome::Works);
    assert!(health.is_good(NODE, Purpose::Read) && !health.is_good(NODE, Purpose::Write));
    assert!(health.is_good(NODE, Purpose::Delete));
    assert!(health.is_good(NodeId::new(2), Purpose::Write));
}

#[compio_sim::test]
async fn test_as_much_goes_to_each_node_as_is_allowed() {
    let rates = Rates::new(1000, 4000);
    let take = async |node: u64, bytes: u64| sleep(rates.take(NodeId::new(node), bytes)).await;
    let started = Instant::now();
    for _ in 0..10 {
        take(1, 500).await;
    }
    // The last one doesn't wait for its own bytes
    assert_eq!(started.elapsed().as_millis(), 4500);
    // Others don't wait for that
    take(2, 5000).await;
    assert_eq!(started.elapsed().as_millis(), 4500);
    // A repair is faster
    sleep(Duration::from_secs(10)).await;
    rates.is_repair.set(true);
    let started = Instant::now();
    futures_util::future::join_all((0..4).map(|_| take(1, 1000))).await;
    assert_eq!(started.elapsed().as_millis(), 750);
}

#[compio_sim::test]
async fn test_a_pause_saves_nothing_up() {
    let rates = Rates::new(1000, 1000);
    let take = async |bytes: u64| sleep(rates.take(NODE, bytes)).await;
    take(1).await;
    sleep(Duration::from_secs(100)).await;
    let started = Instant::now();
    take(5000).await;
    assert_eq!(started.elapsed().as_millis(), 0);
    take(1).await;
    assert_eq!(started.elapsed().as_millis(), 5000);
}
