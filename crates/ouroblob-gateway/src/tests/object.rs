use super::*;

#[test]
fn test_a_range_ends_with_the_object() {
    assert_eq!(Range::From(3).resolve(10), Some(3..10));
    assert_eq!(Range::Between(3, 5).resolve(10), Some(3..6));
    assert_eq!(Range::Between(3, u64::MAX).resolve(10), Some(3..10));
    assert_eq!(Range::Last(4).resolve(10), Some(6..10));
    assert_eq!(Range::Last(40).resolve(10), Some(0..10));
}

#[test]
fn test_a_range_without_a_byte_is_none() {
    assert_eq!(Range::From(10).resolve(10), None);
    assert_eq!(Range::Between(10, 12).resolve(10), None);
    assert_eq!(Range::Last(0).resolve(10), None);
    assert_eq!(Range::Last(1).resolve(0), None);
}
