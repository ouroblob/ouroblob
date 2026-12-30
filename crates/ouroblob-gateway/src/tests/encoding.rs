use super::*;

#[test]
fn test_all_but_plain_characters_are_encoded() {
    assert_eq!(encode_path("a/B-_.~9 +é"), "a/B-_.~9%20%2B%C3%A9");
    assert_eq!(encode_query("a/b=c"), "a%2Fb%3Dc");
}

#[test]
fn test_a_path_is_decoded() {
    assert_eq!(decode_path("/a%20b+c%2Fd").as_deref(), Some("/a b+c/d"));
    assert_eq!(decode_path("/%ff"), None);
}

#[test]
fn test_a_query_is_decoded() {
    let query = Query::parse("list-type=2&prefix=a%2Bb+c&&uploads&x=1=2").expect("it is right");
    let pairs: Vec<_> = query.iter().collect();
    assert_eq!(pairs, [("list-type", "2"), ("prefix", "a+b c"), ("uploads", ""), ("x", "1=2")]);
    assert!(query.has("uploads"));
    assert_eq!(query.get("Prefix"), None);
    assert_eq!(Query::parse("a=%ff"), None);
}

#[test]
fn test_hex_digits() {
    assert_eq!(hex([0x01, 0xaf]), "01af");
    assert_eq!(unhex("01aF"), Some([0x01, 0xaf]));
    for text in ["", "01a", "01af0", "01af00", "01ag", "é"] {
        assert_eq!(unhex::<2>(text), None, "{text}");
    }
}
