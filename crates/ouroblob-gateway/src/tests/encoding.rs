use std::time::Duration;

use super::*;

#[test]
fn test_a_time_is_written() {
    let time = SystemTime::UNIX_EPOCH + Duration::from_millis(1_369_357_323_045);
    assert_eq!(iso8601(time), "2013-05-24T01:02:03.045Z");
}
