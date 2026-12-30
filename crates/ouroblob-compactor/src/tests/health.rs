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
async fn test_a_node_that_can_not_write_may_still_read() {
    let health = Health::default();
    health.note(NODE, Purpose::Write, Outcome::Costly);
    health.note(NODE, Purpose::Read, Outcome::Works);
    assert!(health.is_good(NODE, Purpose::Read) && !health.is_good(NODE, Purpose::Write));
    assert!(health.is_good(NodeId::new(2), Purpose::Write));
}
