use rusternetes_common::kubernetes_version;
use serde_json::Value;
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

#[test]
fn client_version_reports_workspace_version_in_all_formats() {
    for format in [None, Some("json"), Some("yaml"), Some("kyaml")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_kubectl"));
        command.args(["--server", "http://localhost:6443", "version", "--client"]);
        if let Some(format) = format {
            command.args(["-o", format]);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8(output.stdout).unwrap();
        let document: Value = match format {
            Some("json") => serde_json::from_str(&stdout).unwrap(),
            Some(_) => serde_yaml::from_str(&stdout).unwrap(),
            None => {
                assert_eq!(
                    stdout.lines().next().unwrap(),
                    format!("Client Version: {}", kubernetes_version::GIT_VERSION)
                );
                continue;
            }
        };
        let version = &document["clientVersion"];
        assert_eq!(version["major"], kubernetes_version::MAJOR);
        assert_eq!(version["minor"], kubernetes_version::MINOR);
        assert_eq!(version["gitVersion"], kubernetes_version::GIT_VERSION);
    }
}
