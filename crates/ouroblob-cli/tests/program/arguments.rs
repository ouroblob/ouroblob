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
    assert!(help.contains("ouroblob gateway <config file>"), "{help}");
    let version = format!("ouroblob {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(run(&["--version"]), (true, version, String::new()));
}

#[test]
fn test_wrong_arguments_are_an_error() {
    for args in [&[][..], &["node"], &["node", "a", "b"], &["nod", "a"], &["--help", "a"]] {
        let (success, output, error) = run(args);
        assert!(!success, "{args:?}");
        assert_eq!(output, "");
        assert!(error.contains("--help"), "{error}");
    }
}
