use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

/// Format any serializable value as Kubernetes 1.37 KYAML (KEP-5295).
///
/// KYAML is a strict, unambiguous, always-valid subset of YAML 1.2:
/// - Starts with `---` document separator.
/// - Uses flow-style braces `{...}` for mappings and `[...]` for sequences
///   with multi-line 2-space indentation.
/// - Always double-quotes string values so YAML Norway-problem booleans or
///   version strings (`"NO"`, `"yes"`, `"on"`, `"1.37"`) are never misinterpreted.
/// - Unquotes safe identifier keys while quoting keys with special characters
///   (`/`, `.`, `:`, leading `-`, spaces) or YAML keywords (`true`, `false`, `null`, `yes`, `no`).
/// - Renders numbers, `true`, `false`, and `null` as YAML scalars.
pub fn to_kyaml<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let json_val = serde_json::to_value(value)?;

    to_kyaml_value(&json_val)
}

/// Format a `serde_json::Value` as Kubernetes 1.37 KYAML.
pub fn to_kyaml_value(value: &Value) -> Result<String> {
    let mut out = String::from("---\n");
    format_kyaml_node(&mut out, value, 0)?;
    out.push('\n');

    Ok(out)
}

/// Returns true if a mapping key can be safely rendered unquoted in KYAML.
pub fn is_safe_unquoted_key(key: &str) -> bool {
    if key.is_empty() {
        return false;
    }

    if matches!(
        key.to_ascii_lowercase().as_str(),
        "true"
            | "false"
            | "null"
            | "yes"
            | "no"
            | "on"
            | "off"
            | "y"
            | "n"
            | "~"
            | "nan"
            | "inf"
            | ".nan"
            | ".inf"
            | "-.inf"
            | "+.inf"
    ) {
        return false;
    }

    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };

    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }

    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn format_kyaml_key(out: &mut String, key: &str) -> Result<()> {
    if is_safe_unquoted_key(key) {
        out.push_str(key);
    } else {
        let quoted = serde_json::to_string(key)?;
        out.push_str(&quoted);
    }

    Ok(())
}

fn format_kyaml_node(out: &mut String, value: &Value, indent: usize) -> Result<()> {
    match value {
        Value::Null => {
            out.push_str("null");
        }
        Value::Bool(b) => {
            out.push_str(if *b { "true" } else { "false" });
        }
        Value::Number(n) => {
            out.push_str(&n.to_string());
        }
        Value::String(s) => {
            let quoted = serde_json::to_string(s)?;
            out.push_str(&quoted);
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                out.push_str("[]");
                return Ok(());
            }

            out.push_str("[\n");
            let child_pad = "  ".repeat(indent + 1);
            for (idx, item) in arr.iter().enumerate() {
                out.push_str(&child_pad);
                format_kyaml_node(out, item, indent + 1)?;
                if idx + 1 < arr.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&"  ".repeat(indent));
            out.push(']');
        }
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{}");
                return Ok(());
            }

            out.push_str("{\n");
            let child_pad = "  ".repeat(indent + 1);
            for (idx, (k, v)) in map.iter().enumerate() {
                out.push_str(&child_pad);
                format_kyaml_key(out, k)?;
                out.push_str(": ");
                format_kyaml_node(out, v, indent + 1)?;
                if idx + 1 < map.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&"  ".repeat(indent));
            out.push('}');
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_kyaml_pod_and_round_trip() {
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "web-pod",
                "namespace": "default",
                "labels": {
                    "app.kubernetes.io/name": "web",
                    "app.kubernetes.io/version": "1.37",
                    "country": "NO",
                    "feature-flag": "on",
                    "enabled": "yes",
                    "true": "keyword-key",
                    "-leading-dash": "quoted-key",
                    "key with spaces": "quoted-space",
                    "key:colon": "quoted-colon",
                    "run": "web-pod"
                },
                "annotations": {}
            },
            "spec": {
                "containers": [
                    {
                        "name": "nginx",
                        "image": "nginx:1.27",
                        "ports": [
                            {
                                "containerPort": 80,
                                "protocol": "TCP"
                            }
                        ],
                        "env": [
                            {
                                "name": "MULTILINE_SCRIPT",
                                "value": "line1\nline2\t\"quoted\"\\slash"
                            }
                        ],
                        "resources": {}
                    }
                ],
                "initContainers": [],
                "hostNetwork": false,
                "activeDeadlineSeconds": null,
                "priority": 100
            }
        });

        let kyaml = to_kyaml(&pod).unwrap();

        assert!(kyaml.starts_with("---\n{\n"));
        assert!(kyaml.contains("  apiVersion: \"v1\""));
        assert!(kyaml.contains("  kind: \"Pod\""));
        assert!(kyaml.contains("\"app.kubernetes.io/name\": \"web\""));
        assert!(kyaml.contains("\"app.kubernetes.io/version\": \"1.37\""));
        assert!(kyaml.contains("country: \"NO\""));
        assert!(kyaml.contains("feature-flag: \"on\""));
        assert!(kyaml.contains("enabled: \"yes\""));
        assert!(kyaml.contains("\"true\": \"keyword-key\""));
        assert!(kyaml.contains("\"-leading-dash\": \"quoted-key\""));
        assert!(kyaml.contains("\"key with spaces\": \"quoted-space\""));
        assert!(kyaml.contains("\"key:colon\": \"quoted-colon\""));
        assert!(kyaml.contains("annotations: {}"));
        assert!(kyaml.contains("initContainers: []"));
        assert!(kyaml.contains("hostNetwork: false"));
        assert!(kyaml.contains("activeDeadlineSeconds: null"));
        assert!(kyaml.contains("priority: 100"));

        let round_trip: Value = serde_yaml::from_str(&kyaml).unwrap();
        assert_eq!(round_trip, pod);
    }

    #[test]
    fn test_kyaml_deployment_round_trip() {
        let deployment = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "api-deploy",
                "namespace": "prod",
                "labels": {
                    "app.kubernetes.io/part-of": "rusternetes",
                    "tier": "backend"
                }
            },
            "spec": {
                "replicas": 3,
                "paused": false,
                "selector": {
                    "matchLabels": {
                        "app.kubernetes.io/part-of": "rusternetes"
                    }
                },
                "template": {
                    "metadata": {
                        "labels": {
                            "app.kubernetes.io/part-of": "rusternetes",
                            "norway": "no"
                        }
                    },
                    "spec": {
                        "containers": [
                            {
                                "name": "api",
                                "image": "registry.example.com/api:1.37",
                                "args": ["--v=2", "--alsologtostderr=false"]
                            }
                        ]
                    }
                }
            }
        });

        let kyaml = to_kyaml(&deployment).unwrap();
        let parsed: Value = serde_yaml::from_str(&kyaml).unwrap();

        assert_eq!(parsed, deployment);
    }

    #[test]
    fn test_kyaml_empty_collections_and_scalars() {
        let empty_obj = json!({});
        let kyaml_obj = to_kyaml(&empty_obj).unwrap();
        assert_eq!(kyaml_obj, "---\n{}\n");
        assert_eq!(
            serde_yaml::from_str::<Value>(&kyaml_obj).unwrap(),
            empty_obj
        );

        let empty_arr = json!([]);
        let kyaml_arr = to_kyaml(&empty_arr).unwrap();
        assert_eq!(kyaml_arr, "---\n[]\n");
        assert_eq!(
            serde_yaml::from_str::<Value>(&kyaml_arr).unwrap(),
            empty_arr
        );
    }

    #[test]
    fn test_is_safe_unquoted_key() {
        assert!(is_safe_unquoted_key("apiVersion"));
        assert!(is_safe_unquoted_key("feature-flag"));
        assert!(is_safe_unquoted_key("_internal_key_1"));

        assert!(!is_safe_unquoted_key(""));
        assert!(!is_safe_unquoted_key("app.kubernetes.io/name"));
        assert!(!is_safe_unquoted_key("helm.sh/chart"));
        assert!(!is_safe_unquoted_key("-dash-start"));
        assert!(!is_safe_unquoted_key("123numeric"));
        assert!(!is_safe_unquoted_key("key:with:colon"));
        assert!(!is_safe_unquoted_key("key with space"));
        assert!(!is_safe_unquoted_key("true"));
        assert!(!is_safe_unquoted_key("FALSE"));
        assert!(!is_safe_unquoted_key("null"));
        assert!(!is_safe_unquoted_key("yes"));
        assert!(!is_safe_unquoted_key("NO"));
        assert!(!is_safe_unquoted_key("on"));
        assert!(!is_safe_unquoted_key("off"));
    }
}
