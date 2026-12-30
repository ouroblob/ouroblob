use super::*;

fn list() -> VolumeList {
    VolumeList { next: 9, limit: 12, whole: vec![1, 5], open: vec![3, 8] }
}

#[test]
fn test_a_list_is_read_as_it_was_written() {
    let empty = VolumeList { next: 1, limit: 1, ..VolumeList::default() };
    for list in [list(), empty] {
        assert_eq!(VolumeList::decode(&list.encode()), Ok(list));
    }
}

#[test]
fn test_a_damaged_list_is_refused() {
    let whole = list().encode();
    assert_eq!(whole.len(), 100);
    for len in 0..whole.len() {
        VolumeList::decode(&whole[..len]).expect_err("it is cut off");
    }
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 1;
        VolumeList::decode(&damaged).expect_err("it is damaged");
    }
}

#[test]
fn test_impossible_numbers_are_refused() {
    let wrong = [
        VolumeList { next: 13, ..list() },
        VolumeList { limit: u64::MAX, ..list() },
        VolumeList { whole: vec![9], ..list() },
        VolumeList { open: vec![9], ..list() },
    ];
    for list in wrong {
        VolumeList::decode(&list.encode()).expect_err("it can't be so");
    }
    let mut buf = list().encode();
    buf[32] = 5;
    seal(&mut buf);
    VolumeList::decode(&buf).expect_err("there are only four");
}
