use std::time::Duration;

use super::*;

#[test]
fn test_times_are_read_and_written() {
    let time = SystemTime::UNIX_EPOCH + Duration::from_millis(1_369_353_600_000);
    assert_eq!(parse_basic("20130524T000000Z"), Some(time));
    assert_eq!(iso8601(time + Duration::from_millis(3_723_045)), "2013-05-24T01:02:03.045Z");
}

#[test]
fn test_wrong_times_are_refused() {
    for text in [
        "",
        "20130524",
        "20130524T000000",
        "20131324T000000Z",
        "20130524T250000Z",
        "+0130524T000000Z",
        "2013é24T000000Z",
    ] {
        assert_eq!(parse_basic(text), None, "{text}");
    }
}
