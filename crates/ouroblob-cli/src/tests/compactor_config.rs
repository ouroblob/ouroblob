use std::fs;

use compio::runtime::Runtime;
use ouroblob_archive::SharedKey;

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
        "interval = \"90s\"\nmin_age = \"2d\"\ndelete_delay = \"3h\"\nmax_used = 0.25\nmax_difference = 0.2\nzone_safe_groups = false\nmax_rate = 7\nrepair_rate = 9\nmax_memory = 300\nrepair_after = \"30m\"\ncheck_interval = \"7d\"\n",
    );
    let options = config.expect("reads it").compactor();
    assert_eq!((options.interval, options.min_age, options.repair_after), (HOUR / 40, 48 * HOUR, HOUR / 2));
    assert!(!options.zone_safe_groups);
    assert_eq!(options.check_interval, 7 * 24 * HOUR);
    assert_eq!((options.repair_rate, options.max_memory), (9 << 20, 300 << 20));
    assert_eq!(options.max_difference, 0.2);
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
        ("max_difference = 0.01", "from 0.02 to 1"),
        ("max_difference = nan", "from 0.02 to 1"),
        ("max_rate = 0", "nonzero"),
        ("cluster.secret = \"short\"", "32 characters or more"),
        ("max_age = \"1d\"", "unknown field"),
    ] {
        let error = read(text).expect_err(text);
        assert!(error.contains(reason), "{text}: {error}");
    }
}

const ARCHIVE: &str = "[archive]\nendpoint = \"https://s3.example.com\"\nbucket = \"cold\"\naccess_key = \"a\"\nsecret_key = \"hidden\"\n";

#[test]
fn test_old_data_goes_into_an_archive_only_if_the_config_says_when() {
    assert!(read("").expect("reads it").archive().is_none());
    let options = read(ARCHIVE).expect("reads it").archive().expect("there is one");
    assert_eq!((options.prefix.as_str(), options.after, options.keep), ("ouroblob/", None, Duration::ZERO));
    assert_eq!((options.bucket.within, options.wait), (HOUR / 30, 24 * HOUR));
    assert_eq!(options.watch * ouroblob_compactor::WATCHES, HOUR, "the least that the config takes");

    let more = "after = \"30d\"\nkeep = \"7d\"\nprefix = \"\"\ntimeout = \"9s\"\nregion = \"home\"\nbucket_in_host = true";
    let config = read(&format!("{ARCHIVE}{more}")).expect("reads it");
    assert!(!format!("{config:?}").contains("hidden"));
    let options = config.archive().expect("there is one");
    assert_eq!((options.after, options.keep), (Some(30 * 24 * HOUR), 7 * 24 * HOUR));
    assert_eq!((options.prefix.as_str(), options.bucket.region.as_str()), ("", "home"));
    assert_eq!((options.bucket.within, options.bucket.patience), (HOUR / 400, HOUR / 1200));
    assert!(options.bucket.bucket_in_host);
}

#[test]
fn test_wrong_archives() {
    for (wrong, reason) in [
        ("prefix = \"/a\"", "start with a slash"),
        ("timeout = \"0s\"", "at least `1s`"),
        ("wait = \"59m\"", "at least `1h`"),
        ("after = \"30\"", "wrong time `30`"),
        ("ca = \"/ca.crt\"", "such as `${file:/path}`"),
        ("days = 30", "unknown field `days`"),
    ] {
        let error = read(&format!("{ARCHIVE}{wrong}")).expect_err(wrong);
        assert!(error.contains(reason) && !error.contains("hidden"), "{error}");
    }
    let error = read(&ARCHIVE.replace("hidden", "")).expect_err("it has no key");
    assert!(error.contains("can't be empty"), "{error}");
}

#[test]
fn test_only_the_key_of_an_archive_changes_without_a_restart() {
    let apply = |new: &str, running: &Option<(BucketOptions, String)>| {
        let new = read(new).expect("reads it");
        new.apply(&Trust::default(), &new.oxia(), running.as_ref())
    };
    let options = read(ARCHIVE).expect("reads it").archive().expect("there is one");
    let running = Some((options.bucket, options.prefix));
    // Whoever has a clone uses the new one as well
    let of_others = running.clone().expect("it is there").0;
    assert!(apply(&ARCHIVE.replace("hidden", "new"), &running).is_ok());
    assert_eq!(of_others.key, SharedKey::new("a", "new"));
    for wrong in [ARCHIVE.replace("cold", "colder"), format!("{ARCHIVE}prefix = \"b\""), String::new()] {
        assert!(matches!(apply(&wrong, &running), Err(Error::Restart)), "{wrong}");
    }
    assert!(matches!(apply(ARCHIVE, &None), Err(Error::Restart)));
}
