use futures_util::FutureExt;
use futures_util::stream::LocalBoxStream;

use super::*;

/// Returns all that has come, without waiting.
fn heard<T>(stream: &mut LocalBoxStream<'static, T>) -> Vec<T> {
    std::iter::from_fn(|| stream.next().now_or_never().flatten()).collect()
}

#[test]
fn test_changes_that_are_lost_are_missed() {
    let namespace = MemoryNamespace::new(KeyOrder::Hierarchical);
    let keys = namespace.connect("it");
    let put = |steps: &[u64]| {
        let (key, partition) = ("n".to_owned(), Some("p".to_owned()));
        let put = KeyPut { key, partition, steps: steps.to_vec(), ..KeyPut::default() };
        let put = keys.put(put).now_or_never().expect("it doesn't wait").expect("it is there");
        put.expect("it has no condition").0
    };
    let mut changes = keys.changes().now_or_never().expect("it doesn't wait").expect("it is there");
    let mut last = keys.sequence("n", "p").now_or_never().expect("it doesn't wait").expect("it is there");
    let first = put(&[1]);
    assert_eq!((heard(&mut changes).len(), heard(&mut last)), (1, vec![first]));

    namespace.set_losing_changes(true);
    put(&[1]);
    let lost = put(&[1]);
    assert_eq!((heard(&mut changes), heard(&mut last)), (vec![], vec![]));
    namespace.set_losing_changes(false);
    // It isn't told twice that it is over
    namespace.set_losing_changes(false);
    assert_eq!((heard(&mut changes), heard(&mut last)), (vec![KeyChange::Missed], vec![lost]));

    let after = put(&[1]);
    assert_eq!((heard(&mut changes).len(), heard(&mut last)), (1, vec![after]));
}
