use crate::process::program;

/// Runs the program to its end: whether it succeeds, and what it writes.
fn run(args: &[&str]) -> (bool, String, String) {
    let output = program().args(args).output().expect("runs");
    let text = |bytes| String::from_utf8(bytes).expect("text");
    (output.status.success(), text(output.stdout), text(output.stderr))
}

#[test]
fn test_help_and_version() {
    let (success, help, _) = run(&["--help"]);
    assert!(success);
    assert!(help.contains("ouroblob node <config file>"), "{help}");
    assert!(help.contains("ouroblob compactor <config file>"), "{help}");
    assert!(help.contains("ouroblob s3 <config file>"), "{help}");
    assert!(help.contains("ouroblob finish-upgrade <config file>"), "{help}");
    let version = format!("ouroblob {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(run(&["--version"]), (true, version, String::new()));
}

/// `gateway` was the name before 0.3.0.
#[test]
fn test_both_names_of_the_gateway() {
    for name in ["s3", "gateway"] {
        let (success, _, error) = run(&[name, "/missing.toml"]);
        assert!(!success);
        assert!(error.contains("/missing.toml"), "{error}");
    }
}

#[test]
fn test_wrong_arguments_are_an_error() {
    let shelves = [
        &["drain", "a", "1"][..],
        &["drain", "a", "disk", "1"],
        &["undrain", "a", "shelf", "one"],
        &["forget", "a"],
        &["forget", "a", "1", "--now"],
    ];
    let all = [
        &[][..],
        &["node"],
        &["node", "a", "b"],
        &["check"],
        &["finish-upgrade"],
        &["accept-loss"],
        &["nod", "a"],
        &["--help", "a"],
    ];
    for args in all.into_iter().chain(shelves) {
        let (success, output, error) = run(args);
        assert!(!success, "{args:?}");
        assert_eq!(output, "");
        assert!(error.contains("--help"), "{error}");
    }
}

/// It needs Docker, for an Oxia server.
#[test]
fn test_the_status_of_a_cluster_is_for_people_or_programs() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("gateway.toml");
    let oxia = crate::client::cluster_address();
    // What only one of the programs needs is left alone
    let config =
        format!("zone = \"a\"\noxia = {{ address = \"{oxia}\", namespace = \"default\" }}\n[gateway]\n");
    std::fs::write(&path, config).expect("writes it");
    for (more, start) in [(None, ""), (Some("--json"), "{\n  \"nodes\": [")] {
        let output = program().arg("status").arg(&path).args(more).output().expect("runs it");
        let (text, error) =
            (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        assert!(output.status.success(), "{error}");
        assert!(text.starts_with(start), "{text}");
        assert_eq!(text.contains(" free\n"), more.is_none(), "{text}");
    }
}
