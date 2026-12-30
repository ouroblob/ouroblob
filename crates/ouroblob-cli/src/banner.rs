use std::env;
use std::io;
use std::io::IsTerminal;
use std::io::Write;

use ouroblob_gateway::ServerOptions;
use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;

const LOGO: &str = include_str!("logo.txt");

/// The escape codes for the blue of the logo, #0B74F5, and for the end of it.
const BLUE: &str = "\x1b[38;2;11;116;245m";
const RESET: &str = "\x1b[0m";

/// The names and values of what there is to tell.
pub(crate) type Facts = Vec<(&'static str, String)>;

/// Shows the logo and the facts, if somebody looks at stderr.
pub(crate) fn show(facts: &Facts) {
    if io::stderr().is_terminal() {
        let color = env::var_os("NO_COLOR").is_none_or(|value| value.is_empty());
        // The program works without it
        let _ = io::stderr().write_all(banner(facts, color).as_bytes());
    }
}

/// Puts the facts to the right of the logo, in the middle.
fn banner(facts: &Facts, color: bool) -> String {
    let logo = LOGO.lines().collect::<Vec<_>>();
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

/// Returns what a node is.
pub(crate) fn node_facts(oxia: &OxiaOptions, node: &NodeOptions) -> Facts {
    let mut facts = vec![("Node", node.id.to_string())];
    if !node.zone.is_empty() {
        facts.push(("Zone", node.zone.clone()));
    }
    facts.push(("Oxia", format!("{}, namespace {}", oxia.address, oxia.namespace)));
    facts.push(("Shelves", node.dir.display().to_string()));
    facts.push(("Version", env!("CARGO_PKG_VERSION").to_owned()));
    facts
}

/// Returns what a gateway is.
pub(crate) fn gateway_facts(oxia: &OxiaOptions, zone: &str, server: &ServerOptions) -> Facts {
    let mut facts = vec![("Gateway", server.address.to_string())];
    if let Some(domain) = &server.domain {
        facts.push(("Domain", domain.clone()));
    }
    if !zone.is_empty() {
        facts.push(("Zone", zone.to_owned()));
    }
    facts.push(("Oxia", format!("{}, namespace {}", oxia.address, oxia.namespace)));
    facts.push(("Version", env!("CARGO_PKG_VERSION").to_owned()));
    facts
}

/// Returns what a compactor is.
pub(crate) fn compactor_facts(oxia: &OxiaOptions) -> Facts {
    vec![
        ("Compactor", String::new()),
        ("Oxia", format!("{}, namespace {}", oxia.address, oxia.namespace)),
        ("Version", env!("CARGO_PKG_VERSION").to_owned()),
    ]
}

#[cfg(test)]
#[path = "tests/banner.rs"]
mod tests;
