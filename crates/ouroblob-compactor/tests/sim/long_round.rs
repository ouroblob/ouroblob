//! What must not wait until a long round is done.

use compio::time::sleep;
use ouroblob_compactor::CompactorOptions;

use crate::group::old_objects;
use crate::scene::SECOND;
use crate::scene::long;
use crate::scene::options;

/// Times that let a round take hours.
fn slow() -> CompactorOptions {
    CompactorOptions {
        max_rate: 4 << 10,
        max_write_time: 3000 * SECOND,
        min_age: 6000 * SECOND,
        look_again: 21600 * SECOND,
        ..options()
    }
}

/// The copies that a new group takes the place of need as much space as two others.
async fn old_copies_are_freed_while_groups_are_made() {
    let scene = old_objects(150).await;
    sleep(6000 * SECOND).await;
    let (_, compactor) = scene.compactor(slow(), 0.0);
    let numbers = compactor.round().await.expect("works");
    assert!(numbers.groups_made > 1 && numbers.volumes_freed > 0, "{numbers}");
    scene.check(3).await;
}

#[test]
fn test_old_copies_are_freed_while_groups_are_made() {
    long("old_copies_are_freed_while_groups_are_made", old_copies_are_freed_while_groups_are_made);
}
