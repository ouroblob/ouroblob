use futures_util::FutureExt;
use futures_util::future::join;

use super::*;

/// Returns all that has come, without waiting.
fn heard<T>(stream: &mut LocalBoxStream<'static, T>) -> Vec<T> {
    std::iter::from_fn(|| stream.next().now_or_never().flatten()).collect()
}

fn numbered(steps: &[u64]) -> KeyPut {
    let (key, partition) = ("n".to_owned(), Some("p".to_owned()));
    KeyPut { key, partition, steps: steps.to_vec(), ..KeyPut::default() }
}

#[cfg_attr(not(compio_sim), compio::test)]
#[cfg_attr(compio_sim, compio_sim::test)]
async fn test_changes_that_are_lost_are_missed() {
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    let keys = namespace.connect("it");
    let put = async || keys.put(numbered(&[1])).await.expect("it is there").expect("it has no condition").0;
    let mut changes = keys.changes().await.expect("it is there");
    let mut last = keys.sequence("n", "p").await.expect("it is there");
    let first = put().await;
    assert_eq!((heard(&mut changes).len(), heard(&mut last)), (1, vec![first]));

    namespace.set_losing_changes(true);
    put().await;
    let lost = put().await;
    assert_eq!((heard(&mut changes), heard(&mut last)), (vec![], vec![]));
    namespace.set_losing_changes(false);
    // It isn't told twice that it is over
    namespace.set_losing_changes(false);
    assert_eq!((heard(&mut changes), heard(&mut last)), (vec![KeyChange::Missed], vec![lost]));

    let after = put().await;
    assert_eq!((heard(&mut changes).len(), heard(&mut last)), (1, vec![after]));
}

#[cfg_attr(not(compio_sim), compio::test)]
#[cfg_attr(compio_sim, compio_sim::test)]
async fn test_writes_that_go_wrong() {
    let namespace = MemoryNamespace::new(KeyOrder::Natural);
    let keys = namespace.connect("it");
    let ms = Duration::from_millis;
    let put = async |key: &str, value: &'static str, expected| {
        let put = KeyPut { key: key.to_owned(), value: value.into(), expected, ..KeyPut::default() };
        keys.put(put).await.map(|done| done.is_some()).map_err(drop)
    };
    let get = async |key: &str| {
        let found = keys.get(key, Nearest::Equal, &KeyPlace::default()).await.expect("it is there");
        found.map(|found| found.value)
    };

    namespace.set_repeating_new(true);
    // The second time, it is there already
    namespace.fail_write(1, KeyFault::Repeated(ms(20)));
    assert_eq!(put("a", "1", Expected::Absent).await, Ok(true));
    assert_eq!(put("b", "2", Expected::Absent).await, Ok(false));
    assert_eq!(get("b").await, Some("2".into()));
    // Others can come in between
    namespace.fail_write(0, KeyFault::Repeated(ms(20)));
    let other = async {
        sleep(ms(10)).await;
        assert_eq!(put("a", "4", Expected::Any).await, Ok(true));
    };
    assert_eq!(join(put("a", "3", Expected::Any), other).await.0, Ok(true));
    assert_eq!(get("a").await, Some("3".into()));

    namespace.fail_write(0, KeyFault::Lost(ms(1)));
    assert_eq!(put("a", "5", Expected::Any).await, Err(()));
    assert_eq!(get("a").await, Some("5".into()));
    namespace.fail_write(0, KeyFault::Dropped(ms(1)));
    assert_eq!(put("a", "6", Expected::Any).await, Err(()));
    assert_eq!(get("a").await, Some("5".into()));
    namespace.fail_write(0, KeyFault::Late { answer: ms(1), done: ms(30) });
    assert_eq!(put("a", "7", Expected::Any).await, Err(()));
    assert_eq!(get("a").await, Some("5".into()));
    sleep(ms(40)).await;
    assert_eq!(get("a").await, Some("7".into()));
    assert!(!namespace.clear_fault());
}
