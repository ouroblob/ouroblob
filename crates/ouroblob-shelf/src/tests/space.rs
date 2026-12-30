use std::fs::File;

use super::*;

#[test]
fn test_the_total_stays_while_the_free_space_goes_down() {
    let file = File::open(env!("CARGO_MANIFEST_DIR")).expect("opens it");
    // Empty, only the part for root is left, some of that is used, and full
    for (free, available) in [(1000, 950), (50, 0), (20, 0), (0, 0)] {
        let mut stat = rustix::fs::fstatvfs(&file).expect("asks for it");
        (stat.f_frsize, stat.f_blocks) = (4096, 1000);
        (stat.f_bfree, stat.f_bavail) = (free, available);
        let space = Space::from(stat);
        assert_eq!((space.total, space.free), (4_096_000, available * 4096));
    }
}
