use super::*;
use crate::Cancel;
use crate::request::Kind;

#[test]
fn test_a_message_never_takes_much_more_memory_than_its_bytes() {
    let cancel = |id| Request { id, kind: Some(Kind::Cancel(Cancel {})) };
    let message = Requests { requests: (1..=MAX_REQUESTS as u64).map(cancel).collect() };
    let mut bytes = message.encode_to_vec();
    assert_eq!(Requests::decode(&bytes[..]).expect("it is right"), message);
    // A field of a later version
    bytes.extend(b"\x12\x01x");
    assert_eq!(Requests::decode(&bytes[..]).expect("it is right"), message);

    let many = b"\x0a\x00".repeat(1 << 20);
    assert_eq!(Requests::decode(&many[..]).expect("it is right").requests.len(), MAX_REQUESTS + 1);
}
