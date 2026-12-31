use super::*;

const GIB: u64 = 1 << 30;

fn shelf(status: ShelfStatus, free_bytes: u64) -> ShelfStats {
    ShelfStats { status, total_bytes: 1000, free_bytes, volumes: 1 }
}

#[test]
fn test_a_shelf_needs_room_for_all_volumes_that_are_written() {
    for (free_bytes, most) in [(0, 0), (GIB - 1, 0), (GIB, 1), (GIB + GIB / 4 - 1, 1), (2 * GIB, 5)] {
        let fits = (0..10).take_while(|writing| has_room(free_bytes, *writing, 0)).count();
        assert_eq!(fits, most, "{free_bytes} bytes");
    }
    assert!(!has_room(u64::MAX - 1, usize::MAX, 0));
    assert!(has_room(5 * GIB, 0, 5 * GIB) && !has_room(5 * GIB, 1, 5 * GIB));
}

#[test]
fn test_users_leave_a_part_of_each_disk_free_but_not_too_much() {
    for (total, reserve, expected) in [
        (100 * GIB, Reserve::Default, 5 * GIB),
        (16_000 * GIB, Reserve::Default, 20 * GIB),
        (10 * GIB, Reserve::Default, GIB),
        (1000 * GIB, Reserve::Percent(50), 500 * GIB),
        (1000 * GIB, Reserve::Bytes(7 * GIB), 7 * GIB),
        (1000 * GIB, Reserve::Bytes(0), GIB),
    ] {
        assert_eq!(reserve.of(total), expected, "{reserve:?} of {total}");
    }
}

#[test]
fn test_a_node_has_the_room_of_the_shelves_that_work() {
    let shelves = [
        (Disk::Ssd, Some(shelf(ShelfStatus::Online, 100))),
        (Disk::Hdd, Some(shelf(ShelfStatus::Online, 7))),
        (Disk::Ssd, None),
        (Disk::Ssd, Some(shelf(ShelfStatus::Full, 1))),
        (Disk::Ssd, Some(shelf(ShelfStatus::Failing, 1))),
        (Disk::Ssd, Some(shelf(ShelfStatus::Online, 200))),
    ];
    let node = add_up(shelves.into_iter());
    assert_eq!(node.ssd, DiskStats { shelves: 5, writable: 2, total_bytes: 3000, free_bytes: 301 });
    assert_eq!(node.hdd, DiskStats { shelves: 1, writable: 1, total_bytes: 1000, free_bytes: 7 });
}

#[test]
fn test_a_change_counts_from_one_percent_on() {
    let old = shelf(ShelfStatus::Online, 500);
    assert!(!shelf_changed(&old, &ShelfStats { volumes: 9, ..old }));
    for (free_bytes, changed) in [(509, false), (510, true), (491, false), (490, true)] {
        assert_eq!(shelf_changed(&old, &shelf(ShelfStatus::Online, free_bytes)), changed, "{free_bytes}");
    }
    assert!(shelf_changed(&old, &shelf(ShelfStatus::Full, 500)));
    assert!(shelf_changed(&old, &ShelfStats { total_bytes: 1001, ..old }));
}

#[test]
fn test_a_node_changes_with_either_kind_of_disk() {
    let disks = DiskStats { shelves: 2, writable: 2, total_bytes: 1000, free_bytes: 500 };
    // It has no hard disks, which is no change either
    let old = NodeStats { ssd: disks, hdd: DiskStats::default() };
    assert!(!node_changed(&old, &old));
    assert!(!node_changed(&old, &NodeStats { ssd: DiskStats { free_bytes: 491, ..disks }, ..old }));
    for ssd in [
        DiskStats { free_bytes: 490, ..disks },
        DiskStats { writable: 1, ..disks },
        DiskStats { shelves: 3, ..disks },
    ] {
        assert!(node_changed(&old, &NodeStats { ssd, ..old }), "{ssd:?}");
    }
    assert!(node_changed(&old, &NodeStats { hdd: disks, ..old }));
}
