//! Seccomp profiles in Docker's format, made into the OCI spec's
//! `linux.seccomp` for one container.

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::backend::SeccompConfig;

/// Docker's and containerd's default profile, unchanged:
/// github.com/moby/profiles, seccomp/v0.2.4, Apache-2.0.
const RUNTIME_DEFAULT: &str = include_str!("seccomp/runtime-default.json");

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Profile {
    default_action: String,
    default_errno_ret: Option<u32>,
    #[serde(default)]
    syscalls: Vec<Rule>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rule {
    #[serde(default)]
    names: Vec<String>,
    name: Option<String>,
    action: String,
    errno_ret: Option<u32>,
    args: Option<Vec<Value>>,
    includes: Option<Condition>,
    excludes: Option<Condition>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Condition {
    caps: Vec<String>,
    arches: Vec<String>,
    min_kernel: Option<String>,
}

impl Rule {
    /// As moby: every capability and the kernel of `includes`, one of its
    /// arches, and nothing of `excludes`.
    fn applies(&self, caps: &[String], kernel: (u32, u32)) -> bool {
        let newer = |c: &Condition| c.min_kernel.as_deref().map(|min| kernel >= version(min));
        let native = |c: &Condition| c.arches.iter().any(|a| a == go_arch());
        self.includes.as_ref().is_none_or(|c| {
            c.caps.iter().all(|cap| caps.contains(cap))
                && (c.arches.is_empty() || native(c))
                && newer(c).unwrap_or(true)
        }) && self.excludes.as_ref().is_none_or(|c| {
            !c.caps.iter().any(|cap| caps.contains(cap)) && !native(c) && !newer(c).unwrap_or(false)
        })
    }
}

/// The `linux.seccomp` of a container with the capabilities `caps`.
pub fn resolve(config: &SeccompConfig, caps: &[String]) -> Result<Option<Value>> {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let kernel = version(&release);
    match config {
        SeccompConfig::Unconfined => Ok(None),
        SeccompConfig::RuntimeDefault => to_oci(RUNTIME_DEFAULT, caps, kernel).map(Some),
        SeccompConfig::Localhost(path) => std::fs::read_to_string(path)
            .map_err(Into::into)
            .and_then(|profile| to_oci(&profile, caps, kernel))
            .with_context(|| format!("cannot load seccomp profile {path}"))
            .map(Some),
    }
}

fn to_oci(profile: &str, caps: &[String], kernel: (u32, u32)) -> Result<Value> {
    let profile: Profile = serde_json::from_str(profile)?;
    let mut syscalls = Vec::new();
    for rule in profile.syscalls {
        if !rule.applies(caps, kernel) {
            continue;
        }
        let mut names = rule.names;
        names.extend(rule.name);
        // Profiles allow calls of other arches too. One that is denied stays:
        // libcontainer refuses the profile when it does not know it.
        if rule.action == "SCMP_ACT_ALLOW" {
            names.retain(|name| exists(name));
        }
        if names.is_empty() {
            continue;
        }
        let mut syscall = json!({"names": names, "action": rule.action});
        if let Some(errno) = rule.errno_ret {
            syscall["errnoRet"] = json!(errno);
        }
        if let Some(args) = rule.args {
            syscall["args"] = json!(args);
        }
        syscalls.push(syscall);
    }
    let mut seccomp = json!({"defaultAction": profile.default_action, "syscalls": syscalls});
    if let Some(errno) = profile.default_errno_ret {
        seccomp["defaultErrnoRet"] = json!(errno);
    }
    Ok(seccomp)
}

/// Whether this arch has the syscall.
fn exists(name: &str) -> bool {
    heimdall_seccomp::Arch::native().is_some_and(|arch| arch.syscall_nr(name).is_some())
}

/// This arch, as Docker calls it.
fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

/// `6.12` of `6.12.3-generic`.
fn version(release: &str) -> (u32, u32) {
    let mut numbers = release
        .split(|c: char| !c.is_ascii_digit())
        .map(|number| number.parse().unwrap_or(0));
    (numbers.next().unwrap_or(0), numbers.next().unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn has(seccomp: &Value, action: &str, name: &str) -> bool {
        seccomp["syscalls"].as_array().unwrap().iter().any(|rule| {
            rule["action"] == action && rule["names"].as_array().unwrap().contains(&json!(name))
        })
    }

    #[test]
    fn the_default_profile_follows_capabilities_and_kernel() {
        let plain = to_oci(RUNTIME_DEFAULT, &[], (6, 12)).unwrap();
        assert_eq!(plain["defaultAction"], "SCMP_ACT_ERRNO");
        assert_eq!(plain["defaultErrnoRet"], 1);
        assert!(has(&plain, "SCMP_ACT_ALLOW", "read"));
        assert!(has(&plain, "SCMP_ACT_ALLOW", "ptrace"));
        assert!(!has(&plain, "SCMP_ACT_ALLOW", "mount"));
        assert!(has(&plain, "SCMP_ACT_ERRNO", "clone3"));

        let admin = to_oci(RUNTIME_DEFAULT, &caps(&["CAP_SYS_ADMIN"]), (6, 12)).unwrap();
        assert!(has(&admin, "SCMP_ACT_ALLOW", "mount"));
        assert!(!has(&admin, "SCMP_ACT_ERRNO", "clone3"));

        let old = to_oci(RUNTIME_DEFAULT, &[], (4, 4)).unwrap();
        assert!(!has(&old, "SCMP_ACT_ALLOW", "ptrace"));
    }

    #[test]
    fn a_syscall_this_arch_lacks_may_be_allowed_but_not_denied() {
        let profile = |action: &str| {
            format!(
                r#"{{"defaultAction": "SCMP_ACT_LOG",
                    "syscalls": [{{"names": ["read", "no_such_call"], "action": "{action}"}}]}}"#
            )
        };
        let allowed = to_oci(&profile("SCMP_ACT_ALLOW"), &[], (6, 12)).unwrap();
        assert_eq!(allowed["syscalls"][0]["names"], json!(["read"]));
        let denied = to_oci(&profile("SCMP_ACT_ERRNO"), &[], (6, 12)).unwrap();
        assert!(has(&denied, "SCMP_ACT_ERRNO", "no_such_call"));
    }

    #[test]
    fn a_missing_profile_names_its_file() {
        let config = SeccompConfig::Localhost("/no/such/profile.json".into());
        let error = resolve(&config, &[]).unwrap_err().to_string();
        assert!(error.contains("/no/such/profile.json"), "{error}");
    }
}
