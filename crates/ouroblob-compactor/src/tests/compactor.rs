use std::pin::pin;

use compio::time::sleep;
use futures_util::future::join_all;
use futures_util::future::poll_immediate;

use super::*;

#[compio_sim::test]
async fn test_only_so_many_have_a_slot_at_once() {
    let slots = Slots::new(3);
    let (now, most) = (Cell::new(0), Cell::new(0));
    let work = async |time: u64| {
        let _slot = slots.take().await;
        now.set(now.get() + 1);
        most.set(most.get().max(now.get()));
        sleep(Duration::from_secs(time)).await;
        now.set(now.get() - 1);
    };
    let start = Instant::now();
    join_all([1, 2, 3, 1, 2, 3].map(work)).await;
    assert_eq!((most.get(), start.elapsed().as_secs()), (3, 5));
}

#[compio_sim::test]
async fn test_one_that_stops_to_wait_keeps_no_other_from_a_slot() {
    let slots = Slots::new(1);
    let slot = slots.take().await;
    {
        let mut first = pin!(slots.take());
        assert!(poll_immediate(&mut first).await.is_none());
        let mut second = pin!(slots.take());
        assert!(poll_immediate(&mut second).await.is_none());
        drop(slot);
        // The first one is dropped after it was told that there is one
        assert!(poll_immediate(&mut second).await.is_some());
    }
    assert!(poll_immediate(pin!(slots.take())).await.is_some());
}
