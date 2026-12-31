use super::*;

#[test]
fn test_when_a_certificate_ends_soon() {
    let day = Duration::from_secs(24 * 3600);
    let start = SystemTime::now();
    for (days, left, is_soon) in [(90, 8, false), (90, 6, true), (90, 0, true), (8, 3, false), (8, 1, true)] {
        let validity = start..start + day * days;
        let now = validity.end - day * left;
        assert_eq!(ends_soon(&validity, now), is_soon.then_some(day * left), "{left} of {days}");
    }
    assert_eq!(ends_soon(&(start..start + day), start + 2 * day), Some(Duration::ZERO));
}
