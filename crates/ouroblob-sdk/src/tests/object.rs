use super::*;

#[test]
fn test_every_time_has_a_year_with_four_digits() {
    let year_10000 = UNIX_EPOCH + Duration::from_secs(253_402_300_800);
    assert_eq!(time(1500), UNIX_EPOCH + Duration::from_millis(1500));
    assert_eq!(time(LAST_MS) + Duration::from_millis(1), year_10000);
    assert!([LAST_MS + 1, u64::MAX].into_iter().all(|ms| time(ms) < year_10000));
}
