use compio::runtime::Runtime;

use super::*;

/// Fills in a text where `A` is `1`, `B` is empty and `C` has all that is special.
fn filled(text: &str) -> Result<String, String> {
    let find = async |name: &str| match name {
        "A" => Some("1".into()),
        "B" => Some(String::new()),
        "C" => Some("\"\\\n${A}".into()),
        "file:/a b/{c" => Some("2".into()),
        _ => None,
    };
    Runtime::new().expect("starts").block_on(fill(text, find))
}

#[test]
fn test_variables_get_their_values() {
    for (text, expected) in [
        ("", ""),
        ("$A {A} $", "$A {A} $"),
        ("id = ${A}", "id = 1"),
        ("${A}${B}-${A}\n", "1-1\n"),
        ("${file:/a b/{c}}", "2}"),
        ("a = 1\n # ${D} ${A\n${A}#${A}", "a = 1\n # ${D} ${A\n1#1"),
    ] {
        assert_eq!(filled(text).as_deref(), Ok(expected));
    }
}

#[test]
fn test_another_value_for_a_variable_that_is_missing_or_empty() {
    for (text, expected) in
        [("${A:-x}", "1"), ("${B:-x}", "x"), ("${D:-x y}-", "x y-"), ("${D:-}", ""), ("${D:-\"}", "\\\"")]
    {
        assert_eq!(filled(text).as_deref(), Ok(expected));
    }
    assert_eq!(filled("${A:-x"), Err("A".to_owned()), "it has no end");
}

#[test]
fn test_any_value_can_be_in_a_string() {
    let table: toml::Table = filled("key = \"${C}\"").expect("fills it").parse().expect("reads it");
    assert_eq!(table["key"].as_str(), Some("\"\\\n${A}"));
}

#[test]
fn test_a_missing_variable_is_an_error() {
    for (text, name) in [
        ("${A} ${D}", "D"),
        ("${}", ""),
        ("${A", "A"),
        ("${A\nb = {}", "A"),
        ("${A B}", "A"),
        ("${file:/d}", "file:/d"),
        ("${file:/a\n}", "file:/a"),
    ] {
        assert_eq!(filled(text), Err(name.to_owned()));
    }
}
