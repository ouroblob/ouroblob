use super::*;

#[test]
fn test_a_setting_is_text_under_a_key_of_its_own() {
    assert_eq!(AUTO_REGISTER_SHELVES.key(), "config:shelf:auto_register");
    let read = |text: &str| AUTO_REGISTER_SHELVES.decode(Some(text.as_bytes()));
    assert!(!read("false").expect("is a bool"));
    // As an editor or `echo` would leave it
    assert!(read("true\n").expect("is a bool"));
}

#[test]
fn test_a_setting_has_a_default_but_a_wrong_value_is_an_error() {
    assert!(AUTO_REGISTER_SHELVES.decode(None).expect("has a default"));
    for text in ["", "yes", "0"] {
        let error = AUTO_REGISTER_SHELVES.decode(Some(text.as_bytes())).expect_err("isn't a bool");
        assert!(matches!(error, Error::Invalid { .. }), "{error}");
    }
}
