use std::fs;

use compio::runtime::Runtime;

use super::*;

const HOUR: Duration = Duration::from_secs(60 * 60);

fn read(text: &str) -> Result<CompactorConfig, String> {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("compactor.toml");
    fs::write(&path, format!("oxia.address = \"oxia:6648\"\n{text}")).expect("writes it");
    Runtime::new().expect("starts").block_on(CompactorConfig::read(&path)).map_err(|error| error.to_string())
}

#[test]
fn test_everything_but_oxia_may_be_left_out() {
    let config = read("").expect("reads it");
    assert_eq!(config.oxia().address, "oxia:6648");
    assert_eq!(config.compactor(), CompactorOptions::default());
}

#[test]
fn test_a_config_with_everything() {
    let config = read(
        "interval = \"90s\"\nmin_age = \"2d\"\ndelete_delay = \"3h\"\nmax_used = 0.25\nmax_rate = 7\nrepair_rate = 9\nmax_memory = 300\nrepair_after = \"30m\"\ncheck_interval = \"7d\"\n",
    );
    let options = config.expect("reads it").compactor();
    assert_eq!((options.interval, options.min_age, options.repair_after), (HOUR / 40, 48 * HOUR, HOUR / 2));
    assert_eq!(options.check_interval, 7 * 24 * HOUR);
    assert_eq!((options.repair_rate, options.max_memory), (9 << 20, 300 << 20));
    assert_eq!((options.delete_delay, options.max_used, options.max_rate), (3 * HOUR, 0.25, 7 << 20));
}

#[test]
fn test_wrong_configs() {
    for (text, reason) in [
        ("min_age = \"23h\"", "at least `24h`"),
        ("min_age = 24", "invalid type"),
        ("interval = \"10\"", "wrong time `10`"),
        ("max_used = 1.1", "from 0 to 1"),
        ("max_used = nan", "from 0 to 1"),
        ("max_rate = 0", "nonzero"),
        ("cluster.secret = \"short\"", "32 characters or more"),
        ("max_age = \"1d\"", "unknown field"),
    ] {
        let error = read(text).expect_err(text);
        assert!(error.contains(reason), "{text}: {error}");
    }
}
