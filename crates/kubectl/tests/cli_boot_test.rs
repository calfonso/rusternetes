use std::process::Command;

#[test]
fn get_help_runs_and_lists_kyaml() {
    let output = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["get", "--help"])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("kyaml"));
}
