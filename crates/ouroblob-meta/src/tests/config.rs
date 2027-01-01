use super::*;

#[test]
fn test_a_config_is_text_under_a_key_of_its_own() {
    assert_eq!(AUTO_REGISTER_SHELVES.key(), "config:shelf:auto_register");
    let read = |text: &str| AUTO_REGISTER_SHELVES.decode(Some(text.as_bytes()));
    assert!(!read("false").expect("is a bool"));
    // As an editor or `echo` would leave it
    assert!(read("true\n").expect("is a bool"));
}

#[test]
fn test_a_config_has_a_default_but_a_wrong_value_is_an_error() {
    assert!(AUTO_REGISTER_SHELVES.decode(None).expect("has a default"));
    for text in ["", "yes", "0"] {
        let error = AUTO_REGISTER_SHELVES.decode(Some(text.as_bytes())).expect_err("isn't a bool");
        assert!(matches!(error, Error::Invalid { .. }), "{error}");
    }
}

#[test]
fn test_a_bucket_has_three_replicas_by_default_and_never_none() {
    assert_eq!(BUCKET_REPLICAS.key(), "config:bucket:replicas");
    assert_eq!(BUCKET_REPLICAS.decode(None).expect("has a default").get(), 3);
    assert!(BUCKET_REPLICAS.decode(Some(b"0")).is_err());
    assert_eq!(VALUE_REPLICAS.key(), "config:value:replicas");
    assert_eq!(VALUE_REPLICAS.decode(None).expect("has a default").get(), 3);
}
