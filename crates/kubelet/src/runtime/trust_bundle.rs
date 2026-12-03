use anyhow::Result;
use rusternetes_common::resources::{ClusterTrustBundle, ClusterTrustBundleProjection};
use rusternetes_common::types::LabelSelector;
use rusternetes_common::Error;
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::{HashMap, HashSet};

pub(super) async fn contents(
    storage: &impl Storage,
    source: &ClusterTrustBundleProjection,
) -> Result<String> {
    let mut bundles = match (&source.name, &source.signer_name, &source.label_selector) {
        (Some(name), None, None) => {
            let key = build_key("clustertrustbundles", None, name);
            match storage.get::<ClusterTrustBundle>(&key).await {
                Ok(bundle) => vec![bundle],
                Err(Error::NotFound(_)) => Vec::new(),
                Err(error) => return Err(error.into()),
            }
        }
        (None, Some(signer), Some(selector)) => storage
            .list::<ClusterTrustBundle>(&build_prefix("clustertrustbundles", None))
            .await?
            .into_iter()
            .filter(|bundle| {
                bundle.spec.signer_name.as_ref() == Some(signer)
                    && matches_labels(selector, bundle.metadata.labels.as_ref())
            })
            .collect(),
        (None, Some(_), None) => Vec::new(),
        _ => anyhow::bail!("ClusterTrustBundle must select either a name or a signer"),
    };

    anyhow::ensure!(
        !bundles.is_empty() || source.optional == Some(true),
        "no ClusterTrustBundle matches projection for {:?} at {:?}",
        source.name.as_ref().or(source.signer_name.as_ref()),
        source.path,
    );

    bundles.sort_unstable_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let mut seen = HashSet::new();
    let mut output = String::new();
    for bundle in bundles {
        for cert in pem::parse_many(&bundle.spec.trust_bundle)? {
            if cert.tag() == "CERTIFICATE" && seen.insert(cert.contents().to_vec()) {
                output.push_str(&pem::encode_config(
                    &cert,
                    pem::EncodeConfig::new().set_line_ending(pem::LineEnding::LF),
                ));
            }
        }
    }

    Ok(output)
}

fn matches_labels(selector: &LabelSelector, labels: Option<&HashMap<String, String>>) -> bool {
    let get = |key| labels.and_then(|labels| labels.get(key));
    selector
        .match_labels
        .iter()
        .flatten()
        .all(|(key, value)| get(key) == Some(value))
        && selector.match_expressions.iter().flatten().all(|expr| {
            let value = get(&expr.key);
            let in_set = value
                .is_some_and(|value| expr.values.as_ref().is_some_and(|set| set.contains(value)));

            match expr.operator.as_str() {
                "In" => in_set,
                "NotIn" => !in_set,
                "Exists" => value.is_some(),
                "DoesNotExist" => value.is_none(),
                _ => false,
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_storage::MemoryStorage;
    use serde_json::json;

    #[tokio::test]
    async fn signer_selection_distinguishes_no_selector_and_empty_selector() {
        let storage = MemoryStorage::new();
        let signer = "example.com/signer";
        let a = "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n";
        let b = "-----BEGIN CERTIFICATE-----\nYg==\n-----END CERTIFICATE-----\n";
        let c = "-----BEGIN CERTIFICATE-----\nYw==\n-----END CERTIFICATE-----\n";

        for (name, signer, team, body) in [
            ("b", signer, "core", format!("{a}\n{b}")),
            ("a", signer, "core", a.into()),
            ("c", signer, "other", c.into()),
            ("d", "example.com/different", "core", String::new()),
        ] {
            let mut bundle = ClusterTrustBundle::new(name, Some(signer.into()), body);
            bundle.metadata.labels = Some(HashMap::from([
                ("team".into(), team.into()),
                ("active".into(), "true".into()),
            ]));
            storage
                .create(&build_key("clustertrustbundles", None, name), &bundle)
                .await
                .unwrap();
        }
        let mut projection = serde_json::from_value::<ClusterTrustBundleProjection>(json!({
            "signerName": signer, "path": "ca.pem",
            "labelSelector": {
                "matchLabels": {"team": "core"},
                "matchExpressions": [
                    {"key": "active", "operator": "In", "values": ["true"]},
                    {"key": "active", "operator": "Exists"},
                    {"key": "retired", "operator": "DoesNotExist"},
                    {"key": "retired", "operator": "NotIn", "values": ["true"]}
                ]
            }
        }))
        .unwrap();

        assert_eq!(
            contents(&storage, &projection).await.unwrap(),
            format!("{a}{b}")
        );
        projection.label_selector = Some(LabelSelector::default());
        assert_eq!(
            contents(&storage, &projection).await.unwrap(),
            format!("{a}{b}{c}")
        );
        projection.label_selector = None;
        assert!(contents(&storage, &projection).await.is_err());
        projection.optional = Some(true);
        assert_eq!(contents(&storage, &projection).await.unwrap(), "");
    }
}
