//! Tells what the daily check has found, which compares all copies with the catalog.

use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::Path;

use compio::runtime::Runtime;
use ouroblob_catalog::Checks;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::RecordCatalog;
use ouroblob_catalog::ShelfCheck;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::Records;
use ouroblob_meta::now_ms;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Returns what to tell, and whether some copies are bad and were not replaced.
pub(crate) fn run(runtime: &Runtime, config: &Path) -> Result<(String, bool), Error> {
    runtime.block_on(async {
        let config: Config = config_file::read(config, |_| Ok(())).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let told = tell(&meta, now_ms()).await;
        meta.close().await?;
        told.map_err(Error::Catalog)
    })
}

async fn tell(
    meta: &(impl Meta + Cluster + Records + Clone),
    now_ms: u64,
) -> Result<(String, bool), CatalogError> {
    let catalog = RecordCatalog::new(meta.clone());
    let (checks, running) = (catalog.check_list().await?, catalog.check_running().await?);
    let mut shelves: BTreeSet<_> = meta.shelf_list().await?.into_iter().map(|(shelf, _)| shelf).collect();
    shelves.extend(checks.keys());
    let ago = |ms: u64| match now_ms.saturating_sub(ms) / 60_000 {
        minutes @ 0..120 => format!("{minutes}m ago"),
        minutes @ 120..2880 => format!("{}h ago", minutes / 60),
        minutes => format!("{}d ago", minutes / 60 / 24),
    };
    let mut told = String::new();
    let mut line = |shelf: &str, begun: &str, columns: [String; 6]| {
        let [compared, skipped, damaged, wrong, missing, replaced] = columns;
        writeln!(
            told,
            "{shelf:<9}{begun:<11}{compared:>12}{skipped:>12}{damaged:>10}{wrong:>10}{missing:>10}{replaced:>10}"
        )
        .expect("a text takes all");
    };
    let heads = ["COMPARED", "SKIPPED", "DAMAGED", "WRONG", "MISSING", "REPLACED"];
    line("SHELF", "BEGUN", heads.map(str::to_owned));
    let mut is_bad = false;
    for shelf in shelves {
        let Some(check) = checks.get(&shelf) else {
            line(&shelf.to_string(), "never", Default::default());
            continue;
        };
        let ShelfCheck { began_ms, compared, skipped, damaged, other, missing, mended, .. } = *check;
        is_bad |= damaged + other + missing > mended;
        let columns = [compared, skipped, damaged, other, missing, mended];
        line(&shelf.to_string(), &ago(began_ms), columns.map(|count| count.to_string()));
    }
    if let Some(running) = running {
        let sum = |count: fn(&ShelfCheck) -> u64| running.shelves.values().map(count).sum::<u64>();
        let bad = sum(|check| check.damaged + check.other + check.missing);
        let (begun, compared) = (ago(running.began_ms), sum(|check| check.compared));
        let replaced = sum(|check| check.mended);
        is_bad |= bad > replaced;
        writeln!(told, "\nThe next check has begun {begun}: {compared} copies are compared so far, {bad} were bad, and {replaced} of these are replaced.")
            .expect("a text takes all");
    }
    Ok((told, is_bad))
}

#[cfg(test)]
#[path = "tests/check.rs"]
mod tests;
