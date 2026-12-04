use std::{env, fs, path::PathBuf};

fn main() {
    let manifest =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap()).join("../../Cargo.toml");
    println!("cargo:rerun-if-changed={}", manifest.display());

    let contents = fs::read_to_string(&manifest)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", manifest.display()));
    let manifest: toml::Table = toml::from_str(&contents).expect("invalid workspace Cargo.toml");
    let version = manifest
        .get("workspace")
        .and_then(|workspace| workspace.get("metadata"))
        .and_then(|metadata| metadata.get("kubernetes"))
        .and_then(|kubernetes| kubernetes.get("version"))
        .and_then(toml::Value::as_str)
        .and_then(|version| semver::Version::parse(version).ok())
        .filter(|version| version.pre.is_empty() && version.build.is_empty())
        .expect("workspace.metadata.kubernetes.version must be a major.minor.patch string");

    println!("cargo:rustc-env=RUSTERNETES_KUBERNETES_VERSION={version}");
    println!(
        "cargo:rustc-env=RUSTERNETES_KUBERNETES_MAJOR={}",
        version.major
    );
    println!(
        "cargo:rustc-env=RUSTERNETES_KUBERNETES_MINOR={}",
        version.minor
    );
}
