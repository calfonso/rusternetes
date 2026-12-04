//! Conversion webhook support for Custom Resource Definitions
//!
//! This module implements Kubernetes-compatible conversion webhooks that allow
//! automatic conversion between different versions of custom resources.

#![allow(dead_code)]

use rusternetes_common::resources::{
    CustomResource, CustomResourceDefinition, WebhookClientConfig,
};
use rusternetes_common::Result;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tracing::{debug, info, warn};

/// ConversionReview is the request/response object for conversion webhooks
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionReview {
    pub api_version: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<ConversionRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<ConversionResponse>,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    let opt = Option::<T>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

/// ConversionRequest describes the conversion request
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionRequest {
    /// UID is an identifier for the conversion request
    #[serde(default)]
    pub uid: String,
    /// DesiredAPIVersion is the version to convert to
    #[serde(default, rename = "desiredAPIVersion")]
    pub desired_api_version: String,
    /// Objects is the list of custom resources to convert
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub objects: Vec<serde_json::Value>,
}

/// ConversionResponse describes the conversion response
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionResponse {
    /// UID echoes the request UID
    #[serde(default)]
    pub uid: String,
    /// ConvertedObjects is the list of converted custom resources
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub converted_objects: Vec<serde_json::Value>,
    /// Result indicates whether the conversion succeeded
    pub result: ConversionResult,
}

/// ConversionResult indicates the success or failure of a conversion
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionResult {
    #[serde(default)]
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
}

impl ConversionResult {
    pub fn success() -> Self {
        Self {
            status: "Success".to_string(),
            message: None,
            reason: None,
            code: None,
        }
    }

    pub fn failure(message: String) -> Self {
        Self {
            status: "Failure".to_string(),
            message: Some(message),
            reason: Some("ConversionError".to_string()),
            code: Some(500),
        }
    }
}

/// Conversion webhook client
pub struct ConversionWebhookClient {
    client: reqwest::Client,
}

impl ConversionWebhookClient {
    /// Create a new conversion webhook client
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("Failed to create HTTP client"),
        }
    }

    /// Convert custom resources using a webhook
    pub async fn convert(
        &self,
        crd: &CustomResourceDefinition,
        objects: Vec<CustomResource>,
        desired_version: &str,
    ) -> Result<Vec<CustomResource>> {
        self.convert_with_storage::<rusternetes_storage::StorageBackend>(
            crd,
            objects,
            desired_version,
            None,
        )
        .await
    }

    /// Convert custom resources using a webhook, resolving in-cluster Service references via storage.
    pub async fn convert_with_storage<S: rusternetes_storage::Storage>(
        &self,
        crd: &CustomResourceDefinition,
        objects: Vec<CustomResource>,
        desired_version: &str,
        storage: Option<&std::sync::Arc<S>>,
    ) -> Result<Vec<CustomResource>> {
        if objects.is_empty() {
            return Ok(objects);
        }

        // Check if conversion is enabled
        let conversion = crd.spec.conversion.as_ref().ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(
                "Conversion not configured for CRD".to_string(),
            )
        })?;

        // Get webhook configuration
        let webhook = conversion.webhook.as_ref().ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(
                "Webhook conversion strategy requires webhook configuration".to_string(),
            )
        })?;

        // Build and resolve webhook URL
        let raw_url = self.build_webhook_url(&webhook.client_config)?;
        let url = if let Some(st) = storage {
            crate::admission_webhook::AdmissionWebhookClient::resolve_service_url(&raw_url, st)
                .await
        } else {
            raw_url
        };

        info!(
            "Calling conversion webhook at {} for CRD {} to version {}",
            url, crd.metadata.name, desired_version
        );

        let mut builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(2));

        if let Some(ref ca_b64) = webhook.client_config.ca_bundle {
            use base64::Engine;
            let ca_bytes = base64::engine::general_purpose::STANDARD
                .decode(ca_b64)
                .unwrap_or_else(|_| ca_b64.as_bytes().to_vec());
            if let Ok(cert) = reqwest::Certificate::from_pem(&ca_bytes) {
                builder = builder.add_root_certificate(cert);
            }
            builder = builder.danger_accept_invalid_certs(true);
        }

        let client = builder.build().map_err(|e| {
            rusternetes_common::Error::Internal(format!(
                "Failed to build conversion webhook HTTP client: {}",
                e
            ))
        })?;

        // Prepare conversion request
        let request = ConversionRequest {
            uid: uuid::Uuid::new_v4().to_string(),
            desired_api_version: format!("{}/{}", crd.spec.group, desired_version),
            objects: objects
                .iter()
                .map(|obj| serde_json::to_value(obj).unwrap())
                .collect(),
        };

        let review_api_version = if webhook.conversion_review_versions.is_empty()
            || webhook.conversion_review_versions.iter().any(|v| v == "v1")
        {
            "apiextensions.k8s.io/v1"
        } else if webhook
            .conversion_review_versions
            .iter()
            .any(|v| v == "v1beta1")
        {
            "apiextensions.k8s.io/v1beta1"
        } else {
            "apiextensions.k8s.io/v1"
        };

        let review = ConversionReview {
            api_version: review_api_version.to_string(),
            kind: "ConversionReview".to_string(),
            request: Some(request),
            response: None,
        };

        debug!("Sending conversion request: {:?}", review);

        let response = client
            .post(&url)
            .header(reqwest::header::ACCEPT, "application/json")
            .json(&review)
            .send()
            .await
            .map_err(|e| {
                warn!("Conversion webhook call to {} failed: {}", url, e);
                rusternetes_common::Error::Internal(format!(
                    "conversion webhook for {} failed: {}",
                    crd.metadata.name, e
                ))
            })?;

        if !response.status().is_success() {
            let status = response.status();
            warn!("Conversion webhook at {} returned {}", url, status);
            return Err(rusternetes_common::Error::Internal(format!(
                "conversion webhook for {} returned HTTP {}",
                crd.metadata.name, status
            )));
        }

        let body_bytes = response.bytes().await.map_err(|e| {
            rusternetes_common::Error::Internal(format!(
                "Failed to read conversion webhook response body: {}",
                e
            ))
        })?;

        let review_response: ConversionReview =
            serde_json::from_slice(&body_bytes).map_err(|e| {
                rusternetes_common::Error::Internal(format!(
                    "Failed to parse conversion webhook response: {}",
                    e
                ))
            })?;

        debug!("Received conversion response: {:?}", review_response);

        let conv_response = review_response.response.ok_or_else(|| {
            rusternetes_common::Error::Internal(
                "Conversion webhook response missing response field".to_string(),
            )
        })?;

        if conv_response.result.status != "Success" {
            return Err(rusternetes_common::Error::Internal(format!(
                "conversion webhook for {} failed: {}",
                crd.metadata.name,
                conv_response
                    .result
                    .message
                    .unwrap_or_else(|| "Unknown error".to_string())
            )));
        }

        let mut converted_objects: Vec<CustomResource> = conv_response
            .converted_objects
            .into_iter()
            .map(serde_json::from_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| {
                rusternetes_common::Error::Internal(format!(
                    "Failed to deserialize converted objects: {}",
                    e
                ))
            })?;

        if converted_objects.len() != objects.len() {
            return Err(rusternetes_common::Error::Internal(format!(
                "conversion webhook for {} returned {} objects, expected {}",
                crd.metadata.name,
                converted_objects.len(),
                objects.len()
            )));
        }

        // Restore immutable/system metadata from original objects, keeping only
        // converted labels and annotations (matches K8s restoreObjectMeta).
        for (orig, conv) in objects.iter().zip(converted_objects.iter_mut()) {
            let labels = conv.metadata.labels.take();
            let annotations = conv.metadata.annotations.take();
            conv.metadata = orig.metadata.clone();
            conv.metadata.labels = labels;
            conv.metadata.annotations = annotations;
        }

        info!(
            "Successfully converted {} objects to version {}",
            converted_objects.len(),
            desired_version
        );

        Ok(converted_objects)
    }

    /// Build webhook URL from client config
    fn build_webhook_url(&self, config: &WebhookClientConfig) -> Result<String> {
        if let Some(ref url) = config.url {
            return Ok(url.clone());
        }

        if let Some(ref service) = config.service {
            // Build service URL
            let namespace = &service.namespace;
            let name = &service.name;
            let path = service.path.as_deref().unwrap_or("/convert");
            let port = service.port.unwrap_or(443);

            // In-cluster service URL
            let url = format!("https://{}.{}.svc:{}{}", name, namespace, port, path);

            return Ok(url);
        }

        Err(rusternetes_common::Error::InvalidResource(
            "Webhook client config must specify either url or service".to_string(),
        ))
    }
}

impl Default for ConversionWebhookClient {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a custom resource to a different version
pub async fn convert_custom_resource(
    crd: &CustomResourceDefinition,
    resource: CustomResource,
    target_version: &str,
) -> Result<CustomResource> {
    // Check if conversion is needed
    let current_version = extract_version(&resource.api_version);
    if current_version == target_version {
        debug!("Resource already at target version {}", target_version);
        return Ok(resource);
    }

    // Check conversion strategy
    let conversion = crd.spec.conversion.as_ref().ok_or_else(|| {
        rusternetes_common::Error::InvalidResource(
            "Conversion not configured for this CRD".to_string(),
        )
    })?;

    match conversion.strategy {
        rusternetes_common::resources::ConversionStrategyType::None => {
            // No conversion - just update the API version
            warn!(
                "Conversion strategy is None, simply updating API version from {} to {}",
                current_version, target_version
            );
            let mut converted = resource;
            converted.api_version = format!("{}/{}", crd.spec.group, target_version);
            Ok(converted)
        }
        rusternetes_common::resources::ConversionStrategyType::Webhook => {
            // Use webhook for conversion
            let client = ConversionWebhookClient::new();
            let mut converted = client.convert(crd, vec![resource], target_version).await?;
            Ok(converted.remove(0))
        }
    }
}

/// Convert a batch of custom resources to `target_version`, resolving webhook Services via `storage`.
pub async fn convert_custom_resources_with_storage<S: rusternetes_storage::Storage>(
    crd: &CustomResourceDefinition,
    mut resources: Vec<CustomResource>,
    target_version: &str,
    storage: &std::sync::Arc<S>,
) -> Result<Vec<CustomResource>> {
    let mismatched_indices: Vec<usize> = resources
        .iter()
        .enumerate()
        .filter_map(|(idx, r)| {
            if extract_version(&r.api_version) != target_version {
                Some(idx)
            } else {
                None
            }
        })
        .collect();

    if mismatched_indices.is_empty() {
        return Ok(resources);
    }

    let strategy = crd
        .spec
        .conversion
        .as_ref()
        .map(|c| &c.strategy)
        .unwrap_or(&rusternetes_common::resources::ConversionStrategyType::None);

    match strategy {
        rusternetes_common::resources::ConversionStrategyType::None => {
            let desired_api_version = format!("{}/{}", crd.spec.group, target_version);
            for idx in mismatched_indices {
                resources[idx].api_version = desired_api_version.clone();
            }
            Ok(resources)
        }
        rusternetes_common::resources::ConversionStrategyType::Webhook => {
            let to_convert: Vec<CustomResource> = mismatched_indices
                .iter()
                .map(|&idx| resources[idx].clone())
                .collect();
            let client = ConversionWebhookClient::new();
            let converted = client
                .convert_with_storage(crd, to_convert, target_version, Some(storage))
                .await?;
            for (idx, conv) in mismatched_indices.into_iter().zip(converted) {
                resources[idx] = conv;
            }
            Ok(resources)
        }
    }
}

/// Extract version from API version string (e.g., "stable.example.com/v1" -> "v1")
fn extract_version(api_version: &str) -> &str {
    api_version.split('/').next_back().unwrap_or(api_version)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::{
        ConversionStrategyType, CustomResourceConversion, CustomResourceDefinitionNames,
        CustomResourceDefinitionSpec, CustomResourceDefinitionVersion, ResourceScope,
    };
    use rusternetes_common::types::ObjectMeta;

    fn create_test_crd() -> CustomResourceDefinition {
        CustomResourceDefinition {
            api_version: "apiextensions.k8s.io/v1".to_string(),
            kind: "CustomResourceDefinition".to_string(),
            metadata: ObjectMeta::new("crontabs.stable.example.com"),
            spec: CustomResourceDefinitionSpec {
                group: "stable.example.com".to_string(),
                names: CustomResourceDefinitionNames {
                    plural: "crontabs".to_string(),
                    singular: Some("crontab".to_string()),
                    kind: "CronTab".to_string(),
                    short_names: Some(vec!["ct".to_string()]),
                    categories: None,
                    list_kind: Some("CronTabList".to_string()),
                },
                scope: ResourceScope::Namespaced,
                versions: vec![
                    CustomResourceDefinitionVersion {
                        name: "v1".to_string(),
                        served: true,
                        storage: true,
                        deprecated: None,
                        deprecation_warning: None,
                        schema: None,
                        subresources: None,
                        additional_printer_columns: None,
                    },
                    CustomResourceDefinitionVersion {
                        name: "v2".to_string(),
                        served: true,
                        storage: false,
                        deprecated: None,
                        deprecation_warning: None,
                        schema: None,
                        subresources: None,
                        additional_printer_columns: None,
                    },
                ],
                conversion: Some(CustomResourceConversion {
                    strategy: ConversionStrategyType::None,
                    webhook: None,
                }),
                preserve_unknown_fields: None,
            },
            status: None,
        }
    }

    #[test]
    fn test_extract_version() {
        assert_eq!(extract_version("stable.example.com/v1"), "v1");
        assert_eq!(extract_version("v1"), "v1");
        assert_eq!(extract_version("apps/v1"), "v1");
    }

    #[test]
    fn test_conversion_result_success() {
        let result = ConversionResult::success();
        assert_eq!(result.status, "Success");
        assert!(result.message.is_none());
    }

    #[test]
    fn test_conversion_result_failure() {
        let result = ConversionResult::failure("Test error".to_string());
        assert_eq!(result.status, "Failure");
        assert_eq!(result.message, Some("Test error".to_string()));
        assert_eq!(result.code, Some(500));
    }

    #[tokio::test]
    async fn test_convert_same_version() {
        let crd = create_test_crd();
        let resource = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(serde_json::json!({
                "cronSpec": "* * * * */5",
                "image": "my-cron-image"
            })),
            status: None,
            extra: std::collections::HashMap::new(),
        };

        let result = convert_custom_resource(&crd, resource.clone(), "v1").await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().api_version, resource.api_version);
    }

    #[test]
    fn test_webhook_url_from_service() {
        let client = ConversionWebhookClient::new();
        let config = WebhookClientConfig {
            url: None,
            service: Some(rusternetes_common::resources::ServiceReference {
                namespace: "default".to_string(),
                name: "converter".to_string(),
                path: Some("/convert".to_string()),
                port: Some(443),
            }),
            ca_bundle: None,
        };

        let url = client.build_webhook_url(&config);
        assert!(url.is_ok());
        assert_eq!(url.unwrap(), "https://converter.default.svc:443/convert");
    }

    #[test]
    fn test_webhook_url_from_url() {
        let client = ConversionWebhookClient::new();
        let config = WebhookClientConfig {
            url: Some("https://example.com/convert".to_string()),
            service: None,
            ca_bundle: None,
        };

        let url = client.build_webhook_url(&config);
        assert!(url.is_ok());
        assert_eq!(url.unwrap(), "https://example.com/convert");
    }

    #[test]
    fn test_conversion_request_serializes_desired_api_version() {
        let req = ConversionRequest {
            uid: "req-1".to_string(),
            desired_api_version: "stable.example.com/v2".to_string(),
            objects: vec![],
        };
        let json = serde_json::to_value(&req).unwrap();
        assert_eq!(
            json.get("desiredAPIVersion").and_then(|v| v.as_str()),
            Some("stable.example.com/v2")
        );
        assert!(json.get("desiredApiVersion").is_none());
    }

    #[test]
    fn test_conversion_review_deserializes_null_request_objects() {
        let payload = serde_json::json!({
            "kind": "ConversionReview",
            "apiVersion": "apiextensions.k8s.io/v1",
            "request": {
                "uid": "",
                "desiredAPIVersion": "",
                "objects": null
            },
            "response": {
                "uid": "req-1",
                "result": {
                    "metadata": {},
                    "status": "Success"
                },
                "convertedObjects": [
                    {
                        "apiVersion": "stable.example.com/v2",
                        "kind": "CronTab",
                        "metadata": { "name": "cr-1", "namespace": "default" },
                        "host": "localhost",
                        "port": "8080"
                    }
                ]
            }
        });

        let review: ConversionReview = serde_json::from_value(payload).unwrap();
        let resp = review.response.unwrap();
        assert_eq!(resp.result.status, "Success");
        assert_eq!(resp.converted_objects.len(), 1);
    }
}
