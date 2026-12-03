// Mutating Admission Policy resources (admissionregistration.k8s.io/v1, KEP-3962 GA)
//
// Defines MutatingAdmissionPolicy and MutatingAdmissionPolicyBinding resources
// for CEL-based admission mutation via ApplyConfiguration or JSONPatch.

use crate::resources::admission_webhook::{MatchCondition, ReinvocationPolicy};
use crate::resources::serde_helpers::empty_string_as_none;
use crate::resources::validating_admission_policy::{
    FailurePolicy, MatchResources, ParamKind, ParamRef, Variable,
};
use crate::types::ObjectMeta;
use serde::{Deserialize, Serialize};

fn default_api_version() -> String {
    "admissionregistration.k8s.io/v1".to_string()
}

fn default_policy_kind() -> String {
    "MutatingAdmissionPolicy".to_string()
}

fn default_binding_kind() -> String {
    "MutatingAdmissionPolicyBinding".to_string()
}

/// MutatingAdmissionPolicy describes the definition of an admission mutation policy
/// that accepts or mutates an object without sending it to a webhook.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MutatingAdmissionPolicy {
    #[serde(default = "default_api_version")]
    pub api_version: String,

    #[serde(default = "default_policy_kind")]
    pub kind: String,

    pub metadata: ObjectMeta,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<MutatingAdmissionPolicySpec>,
}

impl MutatingAdmissionPolicy {
    pub fn new(name: &str) -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_policy_kind(),
            metadata: ObjectMeta::new(name),
            spec: None,
        }
    }
}

/// MutatingAdmissionPolicySpec is the specification of the desired behavior of the admission policy.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MutatingAdmissionPolicySpec {
    /// ParamKind specifies the kind of resources used to parameterize this policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param_kind: Option<ParamKind>,

    /// MatchConstraints specifies what resources this policy is designed to mutate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_constraints: Option<MatchResources>,

    /// Variables contain definitions of variables that can be used in composition of other expressions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variables: Option<Vec<Variable>>,

    /// Mutations contain operations to perform on matching objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutations: Option<Vec<Mutation>>,

    /// FailurePolicy defines how to handle failures for the admission policy.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "empty_string_as_none"
    )]
    pub failure_policy: Option<FailurePolicy>,

    /// MatchConditions is a list of conditions that must be met for a request to be mutated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_conditions: Option<Vec<MatchCondition>>,

    /// ReinvocationPolicy indicates whether mutations may be called multiple times
    /// per MutatingAdmissionPolicyBinding as part of a single admission evaluation.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "empty_string_as_none"
    )]
    pub reinvocation_policy: Option<ReinvocationPolicy>,
}

/// Mutation specifies the CEL expression which is used to apply the mutation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Mutation {
    /// PatchType indicates the patch strategy used.
    pub patch_type: PatchType,

    /// ApplyConfiguration defines the desired configuration values of an object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_configuration: Option<ApplyConfiguration>,

    /// JSONPatch defines a JSON patch operation to perform a mutation to the object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_patch: Option<JSONPatch>,
}

/// PatchType specifies the patch strategy used by a Mutation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PatchType {
    ApplyConfiguration,
    JSONPatch,
}

/// ApplyConfiguration defines the desired configuration values of an object via CEL.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ApplyConfiguration {
    /// Expression will be evaluated by CEL to create an apply configuration.
    pub expression: String,
}

/// JSONPatch defines a JSON Patch mutation via CEL.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct JSONPatch {
    /// Expression will be evaluated by CEL to create a JSON patch (RFC 6902).
    pub expression: String,
}

/// MutatingAdmissionPolicyBinding binds a MutatingAdmissionPolicy with parameterized resources.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MutatingAdmissionPolicyBinding {
    #[serde(default = "default_api_version")]
    pub api_version: String,

    #[serde(default = "default_binding_kind")]
    pub kind: String,

    pub metadata: ObjectMeta,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<MutatingAdmissionPolicyBindingSpec>,
}

impl MutatingAdmissionPolicyBinding {
    pub fn new(name: &str) -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_binding_kind(),
            metadata: ObjectMeta::new(name),
            spec: None,
        }
    }
}

/// MutatingAdmissionPolicyBindingSpec is the specification of the MutatingAdmissionPolicyBinding.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MutatingAdmissionPolicyBindingSpec {
    /// PolicyName references a MutatingAdmissionPolicy name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_name: Option<String>,

    /// ParamRef specifies the parameter resource used to configure the admission control policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param_ref: Option<ParamRef>,

    /// MatchResources limits what resources match this binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_resources: Option<MatchResources>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resources::validating_admission_policy::{
        MatchPolicyType, NamedRuleWithOperations, OperationType, RuleWithOperations,
    };

    #[test]
    fn test_mutating_admission_policy_roundtrip() {
        use chrono::SubsecRound;
        let mut policy = MutatingAdmissionPolicy::new("inject-labels");
        policy.metadata.creation_timestamp = policy
            .metadata
            .creation_timestamp
            .map(|t| t.trunc_subsecs(0));
        policy.spec = Some(MutatingAdmissionPolicySpec {
            param_kind: Some(ParamKind {
                api_version: Some("v1".to_string()),
                kind: "ConfigMap".to_string(),
            }),
            match_constraints: Some(MatchResources {
                namespace_selector: None,
                object_selector: None,
                resource_rules: Some(vec![NamedRuleWithOperations {
                    resource_names: None,
                    rule: RuleWithOperations {
                        operations: Some(vec![OperationType::Create]),
                        api_groups: Some(vec!["".to_string()]),
                        api_versions: Some(vec!["v1".to_string()]),
                        resources: Some(vec!["pods".to_string()]),
                        scope: Some("Namespaced".to_string()),
                    },
                }]),
                exclude_resource_rules: None,
                match_policy: Some(MatchPolicyType::Equivalent),
            }),
            variables: Some(vec![Variable {
                name: "env".to_string(),
                expression: "'prod'".to_string(),
            }]),
            mutations: Some(vec![
                Mutation {
                    patch_type: PatchType::ApplyConfiguration,
                    apply_configuration: Some(ApplyConfiguration {
                        expression: "{'metadata': {'labels': {'env': variables.env}}}".to_string(),
                    }),
                    json_patch: None,
                },
                Mutation {
                    patch_type: PatchType::JSONPatch,
                    apply_configuration: None,
                    json_patch: Some(JSONPatch {
                        expression: "[{'op': 'add', 'path': '/metadata/annotations/mutated', 'value': 'true'}]"
                            .to_string(),
                    }),
                },
            ]),
            failure_policy: Some(FailurePolicy::Fail),
            match_conditions: Some(vec![MatchCondition {
                name: "exclude-system".to_string(),
                expression: "object.metadata.namespace != 'kube-system'".to_string(),
            }]),
            reinvocation_policy: Some(ReinvocationPolicy::IfNeeded),
        });

        let json = serde_json::to_string(&policy).unwrap();
        assert!(json.contains("\"patchType\":\"ApplyConfiguration\""));
        assert!(json.contains("\"patchType\":\"JSONPatch\""));
        assert!(json.contains("\"applyConfiguration\""));
        assert!(json.contains("\"jsonPatch\""));
        assert!(json.contains("\"reinvocationPolicy\":\"IfNeeded\""));

        let decoded: MutatingAdmissionPolicy = serde_json::from_str(&json).unwrap();
        assert_eq!(policy, decoded);
    }

    #[test]
    fn test_mutating_admission_policy_binding_roundtrip() {
        use chrono::SubsecRound;
        let mut binding = MutatingAdmissionPolicyBinding::new("inject-labels-binding");
        binding.metadata.creation_timestamp = binding
            .metadata
            .creation_timestamp
            .map(|t| t.trunc_subsecs(0));
        binding.spec = Some(MutatingAdmissionPolicyBindingSpec {
            policy_name: Some("inject-labels".to_string()),
            param_ref: Some(ParamRef {
                name: Some("my-params".to_string()),
                namespace: Some("default".to_string()),
                selector: None,
                parameter_not_found_action: None,
            }),
            match_resources: None,
        });

        let json = serde_json::to_string(&binding).unwrap();
        assert!(json.contains("\"policyName\":\"inject-labels\""));
        let decoded: MutatingAdmissionPolicyBinding = serde_json::from_str(&json).unwrap();
        assert_eq!(binding, decoded);
    }
}
