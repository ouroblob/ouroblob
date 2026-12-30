use super::*;

/// What a clone says after an error.
fn after(code: i32) -> (bool, bool) {
    let health = Health::default();
    let clone = health.clone();
    health.note(&io::Error::from_raw_os_error(code));
    (clone.failing(), clone.full())
}

#[test]
fn test_only_errors_of_the_disk_count_as_failing() {
    // An I/O error, a file system that is read-only since it had one, a damaged
    // file system, and a disk that is gone
    for code in [5, 30, 117, 19] {
        assert_eq!(after(code), (true, false), "{code}");
    }
    // Too large, no memory, interrupted, try again, and too many open files
    for code in [27, 12, 4, 11, 23, 24] {
        assert_eq!(after(code), (false, false), "{code}");
    }
}

#[test]
fn test_no_space_and_a_quota_that_is_used_up_count_as_full() {
    for code in [28, 122] {
        assert_eq!(after(code), (false, true), "{code}");
    }
}
