use super::*;

#[test]
fn test_times_have_a_number_and_a_unit() {
    for (text, seconds) in [("0s", 0), ("90s", 90), ("10m", 600), ("24h", 86_400), ("7d", 604_800)] {
        assert_eq!(parse(text), Some(Duration::from_secs(seconds)), "{text}");
    }
    for text in ["", "s", "10", "1.5h", "-1s", "+1s", "1 h", "1w", "10ms", "1ß", "18446744073709551615d"] {
        assert_eq!(parse(text), None, "{text}");
    }
}
