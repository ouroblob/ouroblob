use std::env;
use std::io;
use std::io::IsTerminal;
use std::io::Write;

use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;

const LOGO: &str = include_str!("logo.txt");

/// The escape codes for the blue of the logo, #0B74F5, and for the end of it.
const BLUE: &str = "\x1b[38;2;11;116;245m";
const RESET: &str = "\x1b[0m";

/// Shows the logo and what the node is, if somebody looks at stderr.
pub(crate) fn show(oxia: &OxiaOptions, node: &NodeOptions) {
    if io::stderr().is_terminal() {
        let color = env::var_os("NO_COLOR").is_none_or(|value| value.is_empty());
        // The node works without it
        let _ = io::stderr().write_all(banner(oxia, node, color).as_bytes());
    }
}

/// Puts the facts to the right of the logo, in the middle.
fn banner(oxia: &OxiaOptions, node: &NodeOptions, color: bool) -> String {
    let logo = LOGO.lines().collect::<Vec<_>>();
    let facts = facts(oxia, node);
    let above = (logo.len() - facts.len()) / 2;
    let (start, end) = if color { (BLUE, RESET) } else { ("", "") };
    let mut banner = String::new();
    for (index, line) in logo.iter().enumerate() {
        let fact = index.checked_sub(above).and_then(|index| facts.get(index));
        let fact = fact.map(|(name, value)| format!("   {name:<9}{value}")).unwrap_or_default();
        banner += &format!("{start}{line}{end}{fact}\n");
    }
    banner
}

/// The names and values of what there is to tell.
fn facts(oxia: &OxiaOptions, node: &NodeOptions) -> Vec<(&'static str, String)> {
    let mut facts = vec![("Node", node.id.to_string())];
    if !node.zone.is_empty() {
        facts.push(("Zone", node.zone.clone()));
    }
    facts.push(("Oxia", format!("{}, namespace {}", oxia.address, oxia.namespace)));
    facts.push(("Shelves", node.dir.display().to_string()));
    facts.push(("Version", env!("CARGO_PKG_VERSION").to_owned()));
    facts
}

#[cfg(test)]
#[path = "tests/banner.rs"]
mod tests;
