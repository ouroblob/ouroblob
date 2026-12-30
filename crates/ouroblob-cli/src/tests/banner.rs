use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use super::*;

fn node(zone: &str, shelves: usize) -> NodeOptions {
    let disk = |number| if number == 1 { Disk::Hdd } else { Disk::Ssd };
    let shelf = |number| ShelfOptions { dir: format!("/disk{number}").into(), disk: disk(number) };
    NodeOptions { id: NodeId::new(7), zone: zone.into(), shelves: (1..=shelves).map(shelf).collect() }
}

/// What is to the right of the logo in each line, which must be the logo itself.
fn right_of_logo(node: &NodeOptions) -> Vec<String> {
    let banner = banner(&OxiaOptions::new("oxia:6648"), node, false);
    assert_eq!(banner.lines().count(), LOGO.lines().count());
    let lines = banner.lines().zip(LOGO.lines());
    lines.map(|(line, logo)| line.strip_prefix(logo).expect("the logo").to_owned()).collect()
}

#[test]
fn test_the_facts_are_in_the_middle() {
    let expected = [
        "",
        "",
        "   Node     7",
        "   Zone     a",
        "   Oxia     oxia:6648, namespace ouroblob",
        "   Shelves  /disk1 (HDD)",
        "            /disk2 (SSD)",
        concat!("   Version  ", env!("CARGO_PKG_VERSION")),
        "",
        "",
        "",
    ];
    assert_eq!(right_of_logo(&node("a", 2)), expected);
}

#[test]
fn test_an_empty_zone_is_left_out() {
    assert!(right_of_logo(&node("a", 1)).concat().contains("Zone"));
    assert!(!right_of_logo(&node("", 1)).concat().contains("Zone"));
}

#[test]
fn test_shelves_that_do_not_fit_are_counted() {
    let lines = right_of_logo(&node("a", 7));
    assert_eq!(lines[9], "            /disk7 (SSD)");
    let lines = right_of_logo(&node("a", 9));
    assert_eq!(lines[8], "            /disk6 (SSD)");
    assert_eq!(lines[9], "            and 3 more");
    assert!(lines[10].contains("Version"), "{lines:?}");
}

#[test]
fn test_only_the_logo_is_blue() {
    let banner = banner(&OxiaOptions::new("oxia:6648"), &node("a", 1), true);
    for (line, logo) in banner.lines().zip(LOGO.lines()) {
        let rest = line.strip_prefix(&format!("\x1b[38;2;11;116;245m{logo}\x1b[0m")).expect("a blue logo");
        assert!(!rest.contains('\x1b'), "{rest:?}");
    }
}
