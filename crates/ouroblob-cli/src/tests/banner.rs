use ouroblob_node::Reserve;
use ouroblob_types::NodeId;

use super::*;

fn node(zone: &str) -> NodeOptions {
    NodeOptions {
        id: NodeId::new(7),
        zone: zone.into(),
        data_address: String::new(),
        replica_address: String::new(),
        dir: "/data".into(),
        allow_unmounted: false,
        reserve: Reserve::default(),
    }
}

/// What is to the right of the logo in each line, which must be the logo itself.
fn right_of_logo(node: &NodeOptions) -> Vec<String> {
    let banner = banner(&node_facts(&OxiaOptions::new("oxia:6648"), node), false);
    assert_eq!(banner.lines().count(), LOGO.lines().count());
    let lines = banner.lines().zip(LOGO.lines());
    lines.map(|(line, logo)| line.strip_prefix(logo).expect("the logo").to_owned()).collect()
}

#[test]
fn test_the_facts_are_in_the_middle() {
    let expected = [
        "",
        "",
        "",
        "   Node     7",
        "   Zone     a",
        "   Oxia     oxia:6648, namespace ouroblob",
        "   Shelves  /data",
        concat!("   Version  ", env!("CARGO_PKG_VERSION")),
        "",
        "",
        "",
    ];
    assert_eq!(right_of_logo(&node("a")), expected);
}

#[test]
fn test_an_empty_zone_is_left_out() {
    assert!(right_of_logo(&node("a")).concat().contains("Zone"));
    assert!(!right_of_logo(&node("")).concat().contains("Zone"));
}

#[test]
fn test_only_the_logo_is_blue() {
    let banner = banner(&node_facts(&OxiaOptions::new("oxia:6648"), &node("a")), true);
    for (line, logo) in banner.lines().zip(LOGO.lines()) {
        let rest = line.strip_prefix(&format!("\x1b[38;2;11;116;245m{logo}\x1b[0m")).expect("a blue logo");
        assert!(!rest.contains('\x1b'), "{rest:?}");
    }
}
