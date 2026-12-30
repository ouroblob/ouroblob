use super::*;

#[test]
fn test_keys() {
    let uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
    assert_eq!(shelf(uuid), "shelf:01234567-89ab-cdef-0123-456789abcdef");
    assert_eq!(shelf_online(ShelfId::new(5)), "shelf:online:00000000000000000005");
    assert_eq!(node_online(NodeId::new(u64::MAX)), "node:online:18446744073709551615");
}
