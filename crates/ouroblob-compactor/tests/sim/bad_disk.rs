//! Disks that change what is on them, and don't tell.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;

use crate::group::groups;
use crate::group::old_objects;
use crate::group::rounds;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::options;

#[compio_sim::test]
async fn test_a_volume_that_is_damaged_when_it_is_written_gets_into_no_group() {
    let scene = old_objects(40).await;
    let (hooked, damaged) = (scene.clone(), Rc::new(Cell::new(false)));
    let noted = damaged.clone();
    let after = Hook::new(move |call, shelf| {
        if call != "data_close" || noted.replace(true) {
            return Duration::ZERO;
        }
        let scene = hooked.clone();
        let damage = async move {
            let node = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
            let volumes = node.volumes().await.expect("it runs");
            node.rot(volumes.last().expect("it was just written").key.volume).await;
        };
        spawn(damage).detach();
        SECOND
    });
    let (_, compactor) = scene.compactor_with(options(), RemoteNodes { after, ..scene.client.nodes.clone() });
    rounds(&compactor, 200).await;
    assert!(damaged.get() && !groups(&scene).await.is_empty());
    scene.check(3).await;
}
