use super::*;

#[test]
fn test_only_errors_of_the_disk_count() {
    let health = Health::default();
    // Full, over the quota, too large, no memory, interrupted, try again, and
    // too many open files
    for code in [28, 122, 27, 12, 4, 11, 23, 24] {
        let error = io::Error::from_raw_os_error(code);
        health.note(&error);
        assert!(!health.failing(), "{error}");
    }
    // An I/O error, a file system that is read-only since it had one, a damaged
    // file system, and a disk that is gone
    for code in [5, 30, 117, 19] {
        let (health, error) = (Health::default(), io::Error::from_raw_os_error(code));
        let clone = health.clone();
        health.note(&error);
        assert!(clone.failing(), "{error}");
    }
}
