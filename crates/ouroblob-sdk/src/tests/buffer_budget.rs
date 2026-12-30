use super::*;

#[test]
fn test_nobody_gets_more_than_the_limit_unless_it_must() {
    let budget = BufferBudget::new(100);
    let mut first = budget.try_take(60).expect("there is enough");
    assert!(budget.try_take(41).is_none());
    // Another thread has the same budget
    let other = budget.clone();
    let second = std::thread::spawn(move || other.try_take(40)).join().expect("doesn't panic");
    assert_eq!(budget.used(), 100);
    assert!(!first.try_grow(1));
    let forced = budget.take(5);
    assert_eq!(budget.used(), 105);
    assert!(budget.try_take(0).is_none());

    drop((second, forced));
    assert_eq!(budget.used(), 60);
    assert!(first.try_grow(40));
    first.shrink(30);
    assert_eq!(budget.used(), 70);
    // It has only 70 of them
    first.shrink(1000);
    assert_eq!(budget.used(), 0);
    drop(first);
    assert_eq!(budget.used(), 0);
}

#[test]
fn test_a_huge_request_is_refused() {
    let budget = BufferBudget::new(u64::MAX);
    let _some = budget.take(5);
    assert!(budget.try_take(u64::MAX).is_none());
    assert_eq!(budget.used(), 5);
}

#[test]
fn test_the_default_is_a_part_of_the_memory() {
    let limit = BufferBudget::default().limit();
    assert!((MIN_DEFAULT..1 << 50).contains(&limit), "{limit}");
}
