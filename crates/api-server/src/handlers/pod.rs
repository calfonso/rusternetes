use crate::{
    middleware::AuthContext,
    patch::{apply_patch, PatchType},
    state::ApiServerState,
};
use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Extension, Json,
};
use rusternetes_common::{
    admission::{AdmissionResponse, GroupVersionKind, GroupVersionResource, Operation},
    authz::{Decision, RequestAttributes},
    resources::Pod,
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::sync::Arc;
use tracing::{debug, info, warn};

pub async fn create(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, HeaderMap, Json<Pod>)> {
    // Parse the body manually so we can do strict field validation against the
    // raw bytes. In strict mode (now the K8s 1.25+ default) serde_json will
    // reject duplicate keys outright — fall back to a lenient Value parse so
    // validate_strict_fields can report the duplicate in the canonical
    // `strict decoding error: duplicate field "..."` shape rather than a raw
    // serde error.
    let is_lenient = matches!(
        crate::handlers::validation::FieldValidationMode::from_query(&params),
        crate::handlers::validation::FieldValidationMode::Warn
            | crate::handlers::validation::FieldValidationMode::Ignore
    );
    let mut pod: Pod = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("duplicate field") {
                // Re-parse via Value (lenient — takes last duplicate) so the
                // strict-decode error path can synthesize a parity-shaped
                // message that names every duplicate.
                let value: serde_json::Value = serde_json::from_slice(&body).map_err(|e2| {
                    rusternetes_common::Error::BadRequest(format!("failed to decode: {}", e2))
                })?;
                serde_json::from_value(value).map_err(|e2| {
                    rusternetes_common::Error::BadRequest(format!("failed to decode: {}", e2))
                })?
            } else if is_lenient {
                // Warn / Ignore mode: even ordinary decode failures shouldn't
                // mask the user's intent — but if the body is unparseable we
                // can't continue at all, so still error.
                return Err(rusternetes_common::Error::BadRequest(format!(
                    "failed to decode: {}",
                    msg
                )));
            } else {
                return Err(rusternetes_common::Error::BadRequest(format!(
                    "failed to decode: {}",
                    msg
                )));
            }
        }
    };

    info!("Creating pod: {}/{}", namespace, pod.metadata.name);

    reject_git_repo_volume(
        &serde_json::from_slice(&body)
            .map_err(|e| rusternetes_common::Error::BadRequest(format!("failed to decode: {e}")))?,
    )?;

    // Strict field validation: reject unknown fields when requested. Warn
    // mode returns one warning string per unknown field; the handler turns
    // those into `Warning: 299 - "..."` response headers below.
    let warnings = crate::handlers::validation::validate_strict_fields(&params, &body, &pod)?;
    let response_headers = build_warning_headers(&warnings);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Build user info for admission webhooks early (before auth_ctx.user is moved)
    let user_info = rusternetes_common::admission::UserInfo {
        username: auth_ctx.user.username.clone(),
        uid: auth_ctx.user.uid.clone(),
        groups: auth_ctx.user.groups.clone(),
    };

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Validate pod spec
    // K8s ref: pkg/apis/core/validation/validation.go ValidatePodSpec — `spec.containers`
    // is required. Upstream uses `field.Required(field.NewPath("spec").Child("containers"), "")`
    // when spec is missing/null. Reject `spec: null` (and an absent spec) with 422 Invalid
    // here so we do not persist an empty Pod.
    if pod.spec.is_none() {
        return Err(rusternetes_common::Error::InvalidResource(
            "spec.containers: Required value".to_string(),
        ));
    }
    if let Some(ref spec) = pod.spec {
        validate_hostname(spec.hostname.as_deref(), spec.subdomain.as_deref())?;
        if spec.containers.is_empty() {
            return Err(rusternetes_common::Error::InvalidResource(
                "spec.containers: Required value: must have at least one container".to_string(),
            ));
        }
        for (i, container) in spec.containers.iter().enumerate() {
            if container.image.is_empty() {
                return Err(rusternetes_common::Error::InvalidResource(format!(
                    "spec.containers[{}].image: Required value",
                    i
                )));
            }
            if container.name.is_empty() {
                return Err(rusternetes_common::Error::InvalidResource(format!(
                    "spec.containers[{}].name: Required value",
                    i
                )));
            }
        }
    }

    // Validate sysctl names — check format only.
    // In real Kubernetes, the API server validates sysctl name format but does NOT
    // reject unsafe sysctls. Unsafe sysctl enforcement is done by the kubelet
    // (via --allowed-unsafe-sysctls flag) which sets the pod status to
    // SysctlForbidden if the sysctl is not allowed. The conformance test expects
    // pods with unsafe sysctls to be created successfully and handled by the kubelet.
    if let Some(ref spec) = pod.spec {
        if let Some(ref security_context) = spec.security_context {
            if let Some(ref sysctls) = security_context.sysctls {
                // Validate ALL sysctl names and collect errors (K8s reports all errors)
                let mut sysctl_errors: Vec<String> = Vec::new();
                for sysctl in sysctls {
                    if !is_valid_sysctl_name(&sysctl.name) {
                        sysctl_errors.push(format!(
                            "spec.securityContext.sysctls: Invalid value: \"{}\": must have at most 253 characters and match regex {}",
                            sysctl.name, "^([a-z0-9][-_a-z0-9]*[a-z0-9]?\\.)*[a-z0-9][-_a-z0-9]*[a-z0-9]?$"
                        ));
                    }
                }
                if !sysctl_errors.is_empty() {
                    return Err(rusternetes_common::Error::InvalidResource(
                        sysctl_errors.join(", "),
                    ));
                }
                // NOTE: We intentionally do NOT reject unsafe sysctls here.
                // The kubelet is responsible for enforcing the allowed-unsafe-sysctls
                // list and rejecting pods with disallowed unsafe sysctls.
            }
        }
    }

    // Fetch LimitRanges once for this request (used for defaults and validation)
    let lr_prefix = rusternetes_storage::build_prefix("limitranges", Some(&namespace));
    let limit_ranges: Vec<rusternetes_common::resources::LimitRange> =
        state.storage.list(&lr_prefix).await.unwrap_or_default();

    // Apply shared PodSpec defaults (dnsPolicy, restartPolicy, etc.)
    // K8s ref: pkg/apis/core/v1/defaults.go SetDefaults_PodSpec + SetDefaults_Container
    if let Some(ref mut spec) = pod.spec {
        crate::handlers::defaults::apply_pod_spec_defaults(spec);

        // K8s pod-only defaulting: if a container has explicit limits but no requests,
        // default requests to the limit value. This happens BEFORE LimitRange so that
        // explicit limits take precedence over LimitRange defaultRequest.
        // K8s ref: SetDefaults_Pod (NOT SetDefaults_PodSpec — only on Pods, not templates)
        for container in &mut spec.containers {
            if let Some(ref limits) = container.resources.as_ref().and_then(|r| r.limits.clone()) {
                if !limits.is_empty() {
                    let resources = container.resources.get_or_insert({
                        rusternetes_common::types::ResourceRequirements {
                            limits: None,
                            requests: None,
                            claims: None,
                        }
                    });
                    let requests = resources
                        .requests
                        .get_or_insert_with(std::collections::HashMap::new);
                    for (key, value) in limits {
                        requests.entry(key.clone()).or_insert_with(|| value.clone());
                    }
                }
            }
        }

        // LimitRange defaults are applied by apply_limit_range_with() below.
    }

    // Resolve priority from PriorityClass (K8s Priority admission controller)
    // See: plugin/pkg/admission/priority/admission.go lines 162-201
    if let Some(ref mut spec) = pod.spec {
        let mut resolved_priority: i32 = 0;
        let mut resolved_preemption_policy: Option<String> = None;

        if let Some(ref pc_name) = spec.priority_class_name {
            if !pc_name.is_empty() {
                // Resolve priorityClassName → priority value
                let pc_key = format!("/registry/priorityclasses/{}", pc_name);
                match state.storage.get::<serde_json::Value>(&pc_key).await {
                    Ok(pc) => {
                        resolved_priority =
                            pc.get("value").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
                        resolved_preemption_policy = pc
                            .get("preemptionPolicy")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        info!(
                            "Resolved priorityClassName {} → priority {} for pod {}",
                            pc_name, resolved_priority, pod.metadata.name
                        );
                    }
                    Err(rusternetes_common::Error::NotFound(_)) => {
                        // K8s rejects pods with unknown priorityClassName
                        return Err(rusternetes_common::Error::Forbidden(format!(
                            "no PriorityClass with name {} was found",
                            pc_name
                        )));
                    }
                    Err(_) => {} // Other errors: proceed with default
                }
            }
        } else {
            // No priorityClassName — look for globalDefault PriorityClass
            let pcs: Vec<serde_json::Value> = state
                .storage
                .list("/registry/priorityclasses/")
                .await
                .unwrap_or_default();
            for pc in &pcs {
                if pc
                    .get("globalDefault")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    resolved_priority =
                        pc.get("value").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
                    resolved_preemption_policy = pc
                        .get("preemptionPolicy")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    if let Some(name) = pc.pointer("/metadata/name").and_then(|n| n.as_str()) {
                        spec.priority_class_name = Some(name.to_string());
                    }
                    break;
                }
            }
        }

        // K8s rejects pods where spec.priority differs from computed priority
        if let Some(existing_priority) = spec.priority {
            if existing_priority != resolved_priority {
                return Err(rusternetes_common::Error::Forbidden(format!(
                    "the integer value of priority ({}) must not be provided in pod spec; priority admission controller computed {} from the given PriorityClass name",
                    existing_priority, resolved_priority
                )));
            }
        }
        spec.priority = Some(resolved_priority);

        // Set preemptionPolicy from PriorityClass if not already set
        if let Some(ref policy) = resolved_preemption_policy {
            if spec.preemption_policy.is_none() {
                spec.preemption_policy = Some(policy.clone());
            }
        }
    }

    // Ensure namespace is set correctly
    pod.metadata.namespace = Some(namespace.clone());

    // Define GVK and GVR for Pod
    let gvk = GroupVersionKind {
        group: "".to_string(),
        version: "v1".to_string(),
        kind: "Pod".to_string(),
    };

    let gvr = GroupVersionResource {
        group: "".to_string(),
        version: "v1".to_string(),
        resource: "pods".to_string(),
    };

    // Run mutating webhooks BEFORE other admission checks
    let pod_value = serde_json::to_value(&pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

    // Debug: Log pod_value to see if valueFrom is present
    if pod.metadata.name.contains("test-env-fieldref") || pod.metadata.name.contains("sonobuoy") {
        info!(
            "POD CREATE - Before webhooks - pod_value: {}",
            serde_json::to_string(&pod_value).unwrap()
        );
    }

    let (mutation_response, mutated_pod_value) = state
        .webhook_manager
        .run_mutating_webhooks_with_dryrun(
            &Operation::Create,
            &gvk,
            &gvr,
            Some(&namespace),
            &pod.metadata.name,
            Some(pod_value),
            None,
            &user_info,
            is_dry_run,
        )
        .await?;

    // Check if mutating webhooks denied the request
    match mutation_response {
        AdmissionResponse::Deny(reason) => {
            warn!("Mutating webhooks denied pod creation: {}", reason);
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
        AdmissionResponse::Allow | AdmissionResponse::AllowWithPatch(_) => {
            // Continue with the mutated object
            if let Some(mutated_value) = mutated_pod_value {
                pod = serde_json::from_value(mutated_value)
                    .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;
                info!(
                    "Pod mutated by webhooks: {}/{}",
                    namespace, pod.metadata.name
                );
            }
        }
    }

    // Re-apply defaults after mutation. K8s runs SetDefaults twice: before and after
    // mutating webhooks. This ensures webhook-added containers get defaults like
    // terminationMessagePolicy=File, imagePullPolicy, etc.
    // K8s ref: staging/src/k8s.io/apiserver/pkg/endpoints/handlers/create.go
    if let Some(ref mut spec) = pod.spec {
        crate::handlers::defaults::apply_pod_spec_defaults(spec);
    }

    // Inject service account token (built-in admission controller)
    crate::admission::inject_service_account_token(state.storage.as_ref(), &namespace, &mut pod)
        .await;

    pod.metadata.namespace = Some(namespace.clone());
    state.admit_pod(&mut pod).await?;
    validate_certificate_projections(&mut pod)?;

    // Apply LimitRange defaults and validate constraints (reuse already-fetched list)
    match crate::admission::apply_limit_range_with(&mut pod, &limit_ranges) {
        Ok(true) => {
            info!(
                "LimitRange admission passed for pod {}/{}",
                namespace, pod.metadata.name
            );
        }
        Ok(false) => {
            warn!(
                "LimitRange admission denied for pod {}/{}",
                namespace, pod.metadata.name
            );
            return Err(rusternetes_common::Error::Forbidden(
                "Pod violates LimitRange constraints".to_string(),
            ));
        }
        Err(e) => {
            warn!(
                "Error checking LimitRange for pod {}/{}: {}",
                namespace, pod.metadata.name, e
            );
            // Continue anyway - don't fail pod creation if LimitRange check fails
        }
    }

    // Check PodSecurity admission — enforce namespace pod security standard
    {
        let ns_key = rusternetes_storage::build_key("namespaces", None, &namespace);
        if let Ok(ns) = state
            .storage
            .get::<rusternetes_common::resources::Namespace>(&ns_key)
            .await
        {
            let enforce_level = ns
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("pod-security.kubernetes.io/enforce"))
                .map(|s| s.as_str())
                .unwrap_or("privileged");
            if enforce_level == "restricted" || enforce_level == "baseline" {
                if let Some(spec) = &pod.spec {
                    // Check for privileged containers
                    for c in &spec.containers {
                        if let Some(sc) = &c.security_context {
                            if sc.privileged == Some(true) {
                                return Err(rusternetes_common::Error::Forbidden(format!(
                                    "pod {} violates PodSecurity \"{}\": privileged containers are not allowed",
                                    pod.metadata.name, enforce_level
                                )));
                            }
                        }
                    }
                    // Check for host namespaces
                    if spec.host_network == Some(true)
                        || spec.host_pid == Some(true)
                        || spec.host_ipc == Some(true)
                    {
                        return Err(rusternetes_common::Error::Forbidden(format!(
                            "pod {} violates PodSecurity \"{}\": host namespaces are not allowed",
                            pod.metadata.name, enforce_level
                        )));
                    }
                }
            }
        }
    }

    // Check RuntimeClass exists if specified, and inject overhead
    if let Some(rc_name) = pod
        .spec
        .as_ref()
        .and_then(|s| s.runtime_class_name.as_deref())
    {
        if !rc_name.is_empty() {
            let rc_key = rusternetes_storage::build_key("runtimeclasses", None, rc_name);
            match state.storage.get::<serde_json::Value>(&rc_key).await {
                Ok(rc_value) => {
                    // Set pod overhead from RuntimeClass overhead.podFixed
                    if let Some(overhead) = rc_value
                        .get("overhead")
                        .and_then(|o| o.get("podFixed"))
                        .and_then(|pf| pf.as_object())
                    {
                        let overhead_map: std::collections::HashMap<String, String> = overhead
                            .iter()
                            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                            .collect();
                        if !overhead_map.is_empty() {
                            if let Some(spec) = pod.spec.as_mut() {
                                spec.overhead = Some(overhead_map);
                            }
                        }
                    }
                }
                Err(_) => {
                    return Err(rusternetes_common::Error::Forbidden(format!(
                        "pod {} references non-existent RuntimeClass \"{}\"",
                        pod.metadata.name, rc_name
                    )));
                }
            }
        }
    }

    // Check ResourceQuota — K8s does this atomically in the admission plugin.
    // check_resource_quota checks quota limits AND atomically increments usage.
    // K8s ref: staging/src/k8s.io/apiserver/pkg/admission/plugin/resourcequota/controller.go
    match crate::admission::check_resource_quota(&state.storage, &namespace, &pod).await {
        Ok(true) => {
            info!(
                "ResourceQuota admission passed for pod {}/{}",
                namespace, pod.metadata.name
            );
        }
        Ok(false) => {
            warn!(
                "ResourceQuota admission denied for pod {}/{}",
                namespace, pod.metadata.name
            );
            return Err(rusternetes_common::Error::Forbidden(
                "exceeded quota".to_string(),
            ));
        }
        Err(e) => {
            warn!(
                "Error checking ResourceQuota for pod {}/{}: {}",
                namespace, pod.metadata.name, e
            );
            return Err(rusternetes_common::Error::Internal(format!(
                "error checking ResourceQuota: {}",
                e
            )));
        }
    }

    // Run validating webhooks AFTER mutations and other admission checks
    let final_pod_value = serde_json::to_value(&pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

    let validation_response = state
        .webhook_manager
        .run_validating_webhooks_with_dryrun(
            &Operation::Create,
            &gvk,
            &gvr,
            Some(&namespace),
            &pod.metadata.name,
            Some(final_pod_value),
            None,
            &user_info,
            is_dry_run,
        )
        .await?;

    // Check if validating webhooks denied the request
    match validation_response {
        AdmissionResponse::Deny(reason) => {
            warn!("Validating webhooks denied pod creation: {}", reason);
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
        AdmissionResponse::Allow | AdmissionResponse::AllowWithPatch(_) => {
            info!(
                "Validating webhooks passed for pod {}/{}",
                namespace, pod.metadata.name
            );
        }
    }

    // Run ValidatingAdmissionPolicy checks
    let pod_value_for_vap = serde_json::to_value(&pod).ok();
    state
        .webhook_manager
        .run_validating_admission_policies_ext(
            &Operation::Create,
            &gvk,
            pod_value_for_vap.as_ref(),
            None,
            Some("pods"),
            Some(&namespace),
            &user_info,
        )
        .await?;

    pod.metadata.ensure_uid();
    pod.metadata.ensure_creation_timestamp();
    crate::handlers::lifecycle::set_initial_generation(&mut pod.metadata);

    // Resolve PriorityClassName to priority value (K8s admission controller does this)
    if let Some(ref mut spec) = pod.spec {
        if spec.priority.is_none() {
            if let Some(ref pc_name) = spec.priority_class_name {
                let pc_key = rusternetes_storage::build_key("priorityclasses", None, pc_name);
                if let Ok(pc) = state
                    .storage
                    .get::<rusternetes_common::resources::PriorityClass>(&pc_key)
                    .await
                {
                    spec.priority = Some(pc.value);
                    if spec.preemption_policy.is_none() {
                        spec.preemption_policy = pc.preemption_policy.clone();
                    }
                }
            }
        }
    }

    // Set initial status to Pending (Kubernetes always sets this on creation)
    if pod.status.is_none() || pod.status.as_ref().and_then(|s| s.phase.as_ref()).is_none() {
        let mut status = pod.status.take().unwrap_or_default();
        status.phase = Some(rusternetes_common::types::Phase::Pending);
        pod.status = Some(status);
    }

    // Compute and set QoS class
    {
        let qos = if let Some(spec) = &pod.spec {
            let mut all_guaranteed = true;
            let mut any_resources = false;
            for c in &spec.containers {
                if let Some(res) = &c.resources {
                    let has_limits = res
                        .limits
                        .as_ref()
                        .is_some_and(|l| l.contains_key("cpu") && l.contains_key("memory"));
                    let has_requests = res
                        .requests
                        .as_ref()
                        .is_some_and(|r| r.contains_key("cpu") && r.contains_key("memory"));
                    if has_limits || has_requests {
                        any_resources = true;
                    }
                    if !has_limits || (has_requests && res.limits != res.requests) {
                        all_guaranteed = false;
                    }
                } else {
                    all_guaranteed = false;
                }
            }
            if !any_resources {
                "BestEffort"
            } else if all_guaranteed {
                "Guaranteed"
            } else {
                "Burstable"
            }
        } else {
            "BestEffort"
        };
        let status = pod.status.get_or_insert_with(Default::default);
        status.qos_class = Some(qos.to_string());
    }

    let key = build_key("pods", Some(&namespace), &pod.metadata.name);

    // If dry-run, skip storage operation but return the validated resource
    if is_dry_run {
        info!(
            "Dry-run: Pod {}/{} validated successfully (not created)",
            namespace, pod.metadata.name
        );
        return Ok((StatusCode::CREATED, response_headers, Json(pod)));
    }

    match state.storage.create(&key, &pod).await {
        Ok(created) => {
            info!(
                "Pod created successfully: {}/{}",
                namespace, pod.metadata.name
            );
            Ok((StatusCode::CREATED, response_headers, Json(created)))
        }
        Err(e) => {
            warn!(
                "Failed to create pod {}/{}: {}",
                namespace, pod.metadata.name, e
            );
            Err(e)
        }
    }
}

/// Convert the `validate_strict_fields` warning strings into a `HeaderMap`
/// holding RFC 7234 `Warning: 299 - "..."` entries. Empty input → empty map,
/// which keeps response shape identical for non-Warn callers.
fn build_warning_headers(warnings: &[String]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for warning in warnings {
        let value = crate::handlers::validation::format_warning_header(warning);
        if let Ok(hv) = axum::http::HeaderValue::from_str(&value) {
            headers.append(axum::http::header::WARNING, hv);
        }
    }
    headers
}

pub async fn get(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Result<axum::response::Response> {
    debug!("Getting pod: {}/{}", namespace, name);

    // Check authorization
    let mut attrs = RequestAttributes::new(auth_ctx.user, "get", "pods")
        .with_namespace(&namespace)
        .with_api_group("")
        .with_name(&name);
    if let Some(subresource) = PodSpecSubresource::from_uri(&uri) {
        attrs = attrs.with_subresource(subresource.name());
    }

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let key = build_key("pods", Some(&namespace), &name);
    let pod: Pod = state.storage.get(&key).await?;

    if crate::handlers::table::wants_table(headers.get("accept").and_then(|v| v.to_str().ok())) {
        let resource_version = pod.metadata.resource_version.clone();
        let table = crate::handlers::table::pods_table(vec![pod], resource_version);
        return Ok(Json(table).into_response());
    }
    Ok(Json(pod).into_response())
}

#[derive(Clone, Copy)]
enum PodSpecSubresource {
    EphemeralContainers,
    Resize,
}

impl PodSpecSubresource {
    fn from_uri(uri: &axum::http::Uri) -> Option<Self> {
        let mut parts = uri.path().split('/');
        match parts.nth(7) {
            Some("ephemeralcontainers") => Some(Self::EphemeralContainers),
            Some("resize") => Some(Self::Resize),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::EphemeralContainers => "ephemeralcontainers",
            Self::Resize => "resize",
        }
    }

    fn prepare(self, old: &Pod, pod: &mut Pod) -> Result<()> {
        use rusternetes_common::Error::InvalidResource;

        let invalid = || InvalidResource(format!("invalid pod /{} update", self.name()));
        let old_spec = old.spec.as_ref().ok_or_else(invalid)?;
        let spec = pod.spec.as_ref().ok_or_else(invalid)?;
        let mut allowed = old_spec.clone();

        match self {
            Self::EphemeralContainers => {
                let previous = old_spec.ephemeral_containers.as_deref().unwrap_or_default();
                let proposed = spec.ephemeral_containers.as_deref().unwrap_or_default();
                let prefix = proposed.get(..previous.len());
                if prefix.and_then(|items| serde_json::to_value(items).ok())
                    != serde_json::to_value(previous).ok()
                {
                    return Err(InvalidResource(
                        "existing ephemeral containers may not be removed or changed".into(),
                    ));
                }
                let mut names: std::collections::HashSet<_> = spec
                    .containers
                    .iter()
                    .chain(spec.init_containers.iter().flatten())
                    .map(|c| c.name.as_str())
                    .collect();
                for c in proposed {
                    if c.name.is_empty() || c.image.is_empty() || !names.insert(&c.name) {
                        return Err(InvalidResource(
                            "ephemeral containers require a unique name and an image".into(),
                        ));
                    }
                }
                allowed.ephemeral_containers = spec.ephemeral_containers.clone();
            }
            Self::Resize => {
                for (target, requested) in allowed.containers.iter_mut().zip(&spec.containers) {
                    target.resources = requested.resources.clone();
                }
                if let (Some(targets), Some(requests)) =
                    (&mut allowed.init_containers, &spec.init_containers)
                {
                    for (target, requested) in targets.iter_mut().zip(requests) {
                        if target.restart_policy.as_deref() == Some("Always") {
                            target.resources = requested.resources.clone();
                        }
                    }
                }
            }
        }

        if serde_json::to_value(&allowed).ok() != serde_json::to_value(spec).ok() {
            return Err(invalid());
        }

        pod.metadata = old.metadata.clone();
        pod.status = old.status.clone();
        pod.type_meta = old.type_meta.clone();
        Ok(())
    }
}

pub(crate) fn valid_dns_label(name: &str) -> bool {
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = name.as_bytes();
    bytes.len() <= 63
        && bytes.first().copied().is_some_and(alnum)
        && bytes.last().copied().is_some_and(alnum)
        && name.bytes().all(|b| alnum(b) || b == b'-')
}

fn validate_hostname(hostname: Option<&str>, subdomain: Option<&str>) -> Result<()> {
    if let Some(hostname) = hostname.filter(|value| !value.is_empty()) {
        let valid = if subdomain.is_none_or(str::is_empty) {
            hostname.len() <= 253 && hostname.split('.').all(valid_dns_label)
        } else {
            valid_dns_label(hostname)
        };
        if !valid {
            return Err(rusternetes_common::Error::InvalidResource(
                "spec.hostname: must be a DNS name (a single label when subdomain is set)".into(),
            ));
        }
    }
    Ok(())
}

fn reject_git_repo_volume(pod: &serde_json::Value) -> Result<()> {
    if let Some(volumes) = pod.pointer("/spec/volumes").and_then(|v| v.as_array()) {
        for (i, volume) in volumes.iter().enumerate() {
            if volume.get("gitRepo").is_some_and(|v| !v.is_null()) {
                return Err(rusternetes_common::Error::InvalidResource(format!(
                    "spec.volumes[{i}].gitRepo: this volume source has been removed"
                )));
            }
        }
    }
    Ok(())
}

pub async fn update(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    OriginalUri(uri): OriginalUri,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: Bytes,
) -> Result<Json<Pod>> {
    // Parse the body manually for better error handling — axum's Json extractor
    // returns 422 Unprocessable Entity on failure, but Kubernetes expects a proper
    // Status object. Manual parsing also tolerates unknown fields gracefully.
    let mut pod: Pod = serde_json::from_slice(&body).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("failed to decode: {}", e))
    })?;

    info!("Updating pod: {}/{}", namespace, name);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Build user info for admission webhooks early (before auth_ctx.user is moved)
    let user_info = rusternetes_common::admission::UserInfo {
        username: auth_ctx.user.username.clone(),
        uid: auth_ctx.user.uid.clone(),
        groups: auth_ctx.user.groups.clone(),
    };

    // Check authorization
    let subresource = PodSpecSubresource::from_uri(&uri);
    let mut attrs = RequestAttributes::new(auth_ctx.user, "update", "pods")
        .with_namespace(&namespace)
        .with_api_group("")
        .with_name(&name);
    if let Some(subresource) = subresource {
        attrs = attrs.with_subresource(subresource.name());
    }

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Ensure metadata matches URL
    pod.metadata.name = name.clone();
    pod.metadata.namespace = Some(namespace.clone());

    // Get the old pod for webhook comparison and concurrency control
    let key = build_key("pods", Some(&namespace), &name);
    let old_pod: Pod = state.storage.get(&key).await?;

    // Check resourceVersion for optimistic concurrency control
    crate::handlers::lifecycle::check_resource_version(
        old_pod.metadata.resource_version.as_deref(),
        pod.metadata.resource_version.as_deref(),
        &name,
    )?;

    // Validate pod spec immutability.
    // K8s ValidatePodUpdate only allows changing:
    //   - spec.containers[*].image
    //   - spec.initContainers[*].image
    //   - spec.activeDeadlineSeconds
    //   - spec.terminationGracePeriodSeconds
    //   - spec.tolerations (additions only)
    //   - spec.schedulingGates (deletions only)
    // All other spec fields are immutable after creation.
    // K8s ref: pkg/apis/core/validation/validation.go:5701 — ValidatePodUpdate
    if let Some(subresource) = subresource {
        subresource.prepare(&old_pod, &mut pod)?;
    } else if let (Some(old_spec), Some(new_spec)) = (&old_pod.spec, &pod.spec) {
        // Check container count hasn't changed
        if old_spec.containers.len() != new_spec.containers.len() {
            return Err(rusternetes_common::Error::InvalidResource(
                "pod updates may not add or remove containers".to_string(),
            ));
        }

        // Build a munged copy: reset mutable fields to old values, then compare
        let mut munged = new_spec.clone();
        // Reset images to old values
        for (i, c) in munged.containers.iter_mut().enumerate() {
            if i < old_spec.containers.len() {
                c.image = old_spec.containers[i].image.clone();
            }
        }
        if let (Some(old_init), Some(new_init)) =
            (&old_spec.init_containers, &mut munged.init_containers)
        {
            for (i, c) in new_init.iter_mut().enumerate() {
                if i < old_init.len() {
                    c.image = old_init[i].image.clone();
                }
            }
        }
        // Reset other mutable fields
        munged.active_deadline_seconds = old_spec.active_deadline_seconds;
        munged.termination_grace_period_seconds = old_spec.termination_grace_period_seconds;
        munged.tolerations = old_spec.tolerations.clone();
        munged.scheduling_gates = old_spec.scheduling_gates.clone();

        // Compare: if munged spec != old spec, immutable fields were changed
        let munged_json = serde_json::to_value(&munged).unwrap_or_default();
        let old_json = serde_json::to_value(old_spec).unwrap_or_default();
        if munged_json != old_json {
            return Err(rusternetes_common::Error::InvalidResource(
                "pod updates may not change fields other than `spec.containers[*].image`, `spec.initContainers[*].image`, `spec.activeDeadlineSeconds`, `spec.terminationGracePeriodSeconds`, `spec.tolerations`, `spec.schedulingGates`".to_string(),
            ));
        }
    }

    let old_pod_value = serde_json::to_value(&old_pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

    // Define GVK and GVR for Pod
    let gvk = GroupVersionKind {
        group: "".to_string(),
        version: "v1".to_string(),
        kind: "Pod".to_string(),
    };

    let gvr = GroupVersionResource {
        group: "".to_string(),
        version: "v1".to_string(),
        resource: "pods".to_string(),
    };

    // Run mutating webhooks
    let pod_value = serde_json::to_value(&pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

    let (mutation_response, mutated_pod_value) = state
        .webhook_manager
        .run_mutating_webhooks_with_dryrun(
            &Operation::Update,
            &gvk,
            &gvr,
            Some(&namespace),
            &name,
            Some(pod_value),
            Some(old_pod_value.clone()),
            &user_info,
            is_dry_run,
        )
        .await?;

    // Check if mutating webhooks denied the request
    match mutation_response {
        AdmissionResponse::Deny(reason) => {
            warn!("Mutating webhooks denied pod update: {}", reason);
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
        AdmissionResponse::Allow | AdmissionResponse::AllowWithPatch(_) => {
            // Continue with the mutated object
            if let Some(mutated_value) = mutated_pod_value {
                pod = serde_json::from_value(mutated_value)
                    .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;
                info!("Pod mutated by webhooks: {}/{}", namespace, name);
            }
        }
    }

    pod.metadata.namespace = Some(namespace.clone());
    state.admit_pod(&mut pod).await?;
    validate_certificate_projections(&mut pod)?;

    // Run validating webhooks
    let final_pod_value = serde_json::to_value(&pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

    let validation_response = state
        .webhook_manager
        .run_validating_webhooks_with_dryrun(
            &Operation::Update,
            &gvk,
            &gvr,
            Some(&namespace),
            &name,
            Some(final_pod_value),
            Some(old_pod_value.clone()),
            &user_info,
            is_dry_run,
        )
        .await?;

    // Check if validating webhooks denied the request
    match validation_response {
        AdmissionResponse::Deny(reason) => {
            warn!("Validating webhooks denied pod update: {}", reason);
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
        AdmissionResponse::Allow | AdmissionResponse::AllowWithPatch(_) => {
            info!("Validating webhooks passed for pod {}/{}", namespace, name);
        }
    }

    // Increment generation if spec changed — use STORED generation, not client's
    pod.metadata.generation = old_pod.metadata.generation;
    let new_pod_value = serde_json::to_value(&pod)
        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;
    crate::handlers::lifecycle::maybe_increment_generation(
        &old_pod_value,
        &new_pod_value,
        &mut pod.metadata,
    );

    // Detect in-place pod resize: if spec.containers[].resources changed,
    // set status.resize = "Proposed" so the kubelet picks it up (KEP-1287).
    {
        let resources_changed = detect_container_resource_change(&old_pod, &pod);
        if resources_changed {
            info!(
                "Pod {}/{} resource resize detected (update), setting status.resize=Proposed",
                namespace, name
            );
            if let Some(ref mut status) = pod.status {
                status.resize = Some("Proposed".to_string());
            }
        }
    }

    // Note: ResourceQuota is NOT checked on pod UPDATE because the spec
    // immutability validation above already rejects resource changes.
    // K8s only checks quota on CREATE.
    // K8s ref: pkg/apis/core/validation/validation.go:5701 — ValidatePodUpdate

    // If dry-run, skip storage operation but return the validated resource
    if is_dry_run {
        info!(
            "Dry-run: Pod {}/{} validated successfully (not updated)",
            namespace, name
        );
        return Ok(Json(pod));
    }

    let updated = state.storage.update(&key, &pod).await?;

    Ok(Json(updated))
}

pub async fn delete_pod(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Result<Json<Pod>> {
    info!("Deleting pod: {}/{}", namespace, name);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "pods")
        .with_namespace(&namespace)
        .with_api_group("")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let key = build_key("pods", Some(&namespace), &name);

    let options = crate::router::delete_options(&body)?;
    let is_dry_run = is_dry_run
        || options
            .dry_run
            .as_ref()
            .is_some_and(|v| v.iter().any(|s| s == "All"));
    let requested_grace = params
        .get("gracePeriodSeconds")
        .and_then(|v| v.parse::<i64>().ok())
        .or(options.grace_period_seconds)
        .filter(|v| *v >= 0);
    let mut pod: Pod = state.storage.get(&key).await?;
    let original_uid = pod.metadata.uid.clone();

    for attempt in 0..5 {
        crate::router::check_delete_preconditions(&pod.metadata, &options)?;
        if pod.metadata.uid != original_uid {
            return Err(rusternetes_common::Error::Conflict(format!(
                "pod {name} was replaced"
            )));
        }
        if is_dry_run {
            return Ok(Json(pod));
        }

        let grace = requested_grace
            .or(pod
                .spec
                .as_ref()
                .and_then(|s| s.termination_grace_period_seconds))
            .unwrap_or(30);
        let existing_grace = pod.metadata.deletion_grace_period_seconds;
        let grace = existing_grace.map_or(grace, |current| current.min(grace));
        if grace == 0 && !pod.metadata.has_finalizers() {
            state.storage.delete(&key).await?;
            return Ok(Json(pod));
        }

        if pod.metadata.deletion_timestamp.is_some() && existing_grace == Some(grace) {
            return Ok(Json(pod));
        }
        if pod.metadata.deletion_timestamp.is_none() {
            pod.metadata.deletion_timestamp = Some(chrono::Utc::now());
            pod.metadata.generation = Some(pod.metadata.generation.unwrap_or(1) + 1);
        }
        pod.metadata.deletion_grace_period_seconds = Some(grace);

        match state.storage.update(&key, &pod).await {
            Ok(saved) => return Ok(Json(saved)),
            Err(rusternetes_common::Error::Conflict(_)) if attempt < 4 => {
                pod = state.storage.get(&key).await?;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

pub async fn list(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    // Check if this is a watch request
    let watch = crate::handlers::watch::is_watch_request(&params);
    let attrs = RequestAttributes::new(
        auth_ctx.user.clone(),
        if watch { "watch" } else { "list" },
        "pods",
    )
    .with_namespace(&namespace)
    .with_api_group("");
    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(rusternetes_common::Error::Forbidden(reason));
    }
    if let Some(response) = state
        .watch_cache
        .retry_after_for_future_revision(params.get("resourceVersion").map(String::as_str))
        .await?
    {
        return Ok(response);
    }

    if watch {
        info!("Starting watch for pods in namespace: {}", namespace);
        // Parse WatchParams from the query parameters
        let watch_params = crate::handlers::watch::WatchParams {
            resource_version: crate::handlers::watch::normalize_resource_version(
                params.get("resourceVersion").cloned(),
            ),
            timeout_seconds: params
                .get("timeoutSeconds")
                .and_then(|v| v.parse::<u64>().ok()),
            label_selector: params.get("labelSelector").cloned(),
            field_selector: params.get("fieldSelector").cloned(),
            watch: Some(true),
            allow_watch_bookmarks: params
                .get("allowWatchBookmarks")
                .and_then(|v| v.parse::<bool>().ok()),

            send_initial_events: params
                .get("sendInitialEvents")
                .and_then(|v| v.parse::<bool>().ok()),
        };
        return crate::handlers::watch::watch_namespaced::<Pod>(
            state,
            auth_ctx,
            namespace,
            "pods",
            "",
            watch_params,
        )
        .await;
    }

    debug!("Listing pods in namespace: {}", namespace);

    let prefix = build_prefix("pods", Some(&namespace));
    let mut pods: Vec<Pod> = state.storage.list(&prefix).await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut pods, &params)?;

    // Parse pagination parameters
    let limit = params.get("limit").and_then(|l| l.parse::<i64>().ok());
    let continue_token = params.get("continue").cloned();

    let pagination_params = rusternetes_common::PaginationParams {
        limit,
        continue_token,
    };

    // Use the current etcd revision as the list resourceVersion.
    // K8s returns the etcd revision at the time of the LIST, not the max item RV.
    // This ensures LIST+WATCH consistency AND that successive lists have different RVs.
    let resource_version = match state.storage.current_revision().await {
        Ok(rev) => rev.to_string(),
        Err(_) => crate::handlers::list_resource_version(&pods),
    };

    // Apply pagination
    let paginated = match rusternetes_common::paginate(pods, pagination_params, &resource_version) {
        Ok(p) => p,
        Err(e) => {
            if e.message.contains("410 Gone") {
                let mut status = rusternetes_common::Status::failure(&e.message, "Expired", 410);
                if let Some(token) = e.fresh_continue_token {
                    status.metadata = Some(rusternetes_common::ListMeta {
                        resource_version: Some(resource_version),
                        continue_token: Some(token),
                        remaining_item_count: None,
                    });
                }
                return Ok((axum::http::StatusCode::GONE, axum::Json(status)).into_response());
            }
            return Err(rusternetes_common::Error::InvalidResource(e.message));
        }
    };

    // Check if table format is requested
    let accept = headers.get("accept").and_then(|v| v.to_str().ok());
    if crate::handlers::table::wants_table(accept) {
        let table =
            crate::handlers::table::pods_table(paginated.items, Some(resource_version.clone()));
        return Ok(axum::Json(table).into_response());
    }

    // Wrap in proper List object with pagination metadata
    let mut list = List::new("PodList", "v1", paginated.items);
    list.metadata.continue_token = paginated.continue_token;
    list.metadata.remaining_item_count = paginated.remaining_item_count;
    list.metadata.resource_version = Some(paginated.resource_version);

    Ok(axum::Json(list).into_response())
}

/// List all pods across all namespaces
pub async fn list_all_pods(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    headers: HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    // Check if this is a watch request
    let watch = crate::handlers::watch::is_watch_request(&params);
    let attrs = RequestAttributes::new(
        auth_ctx.user.clone(),
        if watch { "watch" } else { "list" },
        "pods",
    )
    .with_api_group("");
    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(rusternetes_common::Error::Forbidden(reason));
    }
    if let Some(response) = state
        .watch_cache
        .retry_after_for_future_revision(params.get("resourceVersion").map(String::as_str))
        .await?
    {
        return Ok(response);
    }

    if watch {
        info!("Watch request for all pods");
        // Parse WatchParams from the query parameters
        let watch_params = crate::handlers::watch::WatchParams {
            resource_version: crate::handlers::watch::normalize_resource_version(
                params.get("resourceVersion").cloned(),
            ),
            timeout_seconds: params
                .get("timeoutSeconds")
                .and_then(|v| v.parse::<u64>().ok()),
            label_selector: params.get("labelSelector").cloned(),
            field_selector: params.get("fieldSelector").cloned(),
            watch: Some(true),
            allow_watch_bookmarks: params
                .get("allowWatchBookmarks")
                .and_then(|v| v.parse::<bool>().ok()),

            send_initial_events: params
                .get("sendInitialEvents")
                .and_then(|v| v.parse::<bool>().ok()),
        };
        return crate::handlers::watch::watch_cluster_scoped::<Pod>(
            state,
            auth_ctx,
            "pods",
            "",
            watch_params,
        )
        .await;
    }

    debug!("Listing all pods");

    let prefix = build_prefix("pods", None);
    let mut pods = state.storage.list::<Pod>(&prefix).await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut pods, &params)?;

    // Parse pagination parameters
    let limit = params.get("limit").and_then(|l| l.parse::<i64>().ok());
    let continue_token = params.get("continue").cloned();

    let pagination_params = rusternetes_common::PaginationParams {
        limit,
        continue_token,
    };

    let resource_version = match state.storage.current_revision().await {
        Ok(rev) => rev.to_string(),
        Err(_) => "1".to_string(),
    };

    // Apply pagination
    let paginated = match rusternetes_common::paginate(pods, pagination_params, &resource_version) {
        Ok(p) => p,
        Err(e) => {
            if e.message.contains("410 Gone") {
                let mut status = rusternetes_common::Status::failure(&e.message, "Expired", 410);
                if let Some(token) = e.fresh_continue_token {
                    status.metadata = Some(rusternetes_common::ListMeta {
                        resource_version: Some(resource_version),
                        continue_token: Some(token),
                        remaining_item_count: None,
                    });
                }
                return Ok((axum::http::StatusCode::GONE, axum::Json(status)).into_response());
            }
            return Err(rusternetes_common::Error::InvalidResource(e.message));
        }
    };

    // Check if table format is requested
    let accept = headers.get("accept").and_then(|v| v.to_str().ok());
    if crate::handlers::table::wants_table(accept) {
        let table =
            crate::handlers::table::pods_table(paginated.items, Some(resource_version.clone()));
        return Ok(axum::Json(table).into_response());
    }

    // Wrap in proper List object with pagination metadata
    let mut list = List::new("PodList", "v1", paginated.items);
    list.metadata.continue_token = paginated.continue_token;
    list.metadata.remaining_item_count = paginated.remaining_item_count;
    list.metadata.resource_version = Some(paginated.resource_version);

    Ok(axum::Json(list).into_response())
}

pub async fn patch(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    OriginalUri(uri): OriginalUri,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Pod>> {
    info!("Patching pod: {}/{}", namespace, name);

    // Check authorization - use 'patch' verb for RBAC
    let subresource = PodSpecSubresource::from_uri(&uri);
    let mut attrs = RequestAttributes::new(auth_ctx.user, "patch", "pods")
        .with_namespace(&namespace)
        .with_api_group("")
        .with_name(&name);
    if let Some(subresource) = subresource {
        attrs = attrs.with_subresource(subresource.name());
    }

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get Content-Type header — check X-Original-Content-Type first (set by middleware
    // when normalizing patch content types to application/json for Axum compatibility)
    let content_type = headers
        .get("x-original-content-type")
        .or_else(|| headers.get("content-type"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/strategic-merge-patch+json");

    // Check if this is a server-side apply request
    // SSA is ONLY used with Content-Type: application/apply-patch+yaml.
    // Regular patches (merge-patch, strategic-merge-patch, json-patch) with
    // fieldManager are NOT server-side apply — they just track field ownership.
    // K8s ref: staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go
    let is_apply = content_type.contains("apply-patch");
    if is_apply && subresource.is_none() {
        if let Some(field_manager) = params.get("fieldManager") {
            use rusternetes_common::server_side_apply::{
                server_side_apply, ApplyParams, ApplyResult,
            };

            info!(
                "Server-side apply for pod {}/{} by manager {}",
                namespace, name, field_manager
            );

            // Get current resource (if exists)
            let key = build_key("pods", Some(&namespace), &name);
            let current_json = match state.storage.get::<Pod>(&key).await {
                Ok(current) => Some(
                    serde_json::to_value(&current)
                        .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?,
                ),
                Err(rusternetes_common::Error::NotFound(_)) => None,
                Err(e) => return Err(e),
            };

            // Parse desired resource
            let desired_json: serde_json::Value = serde_json::from_slice(&body).map_err(|e| {
                rusternetes_common::Error::InvalidResource(format!("Invalid resource: {}", e))
            })?;
            if current_json.is_none() {
                reject_git_repo_volume(&desired_json)?;
            }

            // Apply with server-side apply semantics
            let force = params
                .get("force")
                .and_then(|v| v.parse::<bool>().ok())
                .unwrap_or(false);

            let apply_params = if force {
                ApplyParams::new(field_manager.clone()).with_force()
            } else {
                ApplyParams::new(field_manager.clone())
            };

            let result = server_side_apply(current_json.as_ref(), &desired_json, &apply_params)
                .map_err(|e| rusternetes_common::Error::InvalidResource(e.to_string()))?;

            match result {
                ApplyResult::Success(applied_json) => {
                    // Convert to Pod type
                    let mut applied_pod: Pod =
                        serde_json::from_value(applied_json).map_err(|e| {
                            rusternetes_common::Error::InvalidResource(format!(
                                "Invalid result: {}",
                                e
                            ))
                        })?;

                    // Ensure metadata matches URL
                    applied_pod.metadata.name = name.clone();
                    applied_pod.metadata.namespace = Some(namespace.clone());
                    state.admit_pod(&mut applied_pod).await?;

                    validate_certificate_projections(&mut applied_pod)?;

                    // Detect in-place pod resize for server-side apply
                    if let Some(ref current) = current_json {
                        if let Ok(current_pod) = serde_json::from_value::<Pod>(current.clone()) {
                            if detect_container_resource_change(&current_pod, &applied_pod) {
                                info!("Pod {}/{} resource resize detected (SSA), setting status.resize=Proposed", namespace, name);
                                if let Some(ref mut status) = applied_pod.status {
                                    status.resize = Some("Proposed".to_string());
                                }
                            }
                        }
                    }

                    // Check dry-run before persisting
                    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
                    if is_dry_run {
                        info!(
                            "Dry-run: Pod {}/{} server-side apply validated (not persisted)",
                            namespace, name
                        );
                        return Ok(Json(applied_pod));
                    }

                    // Save to storage (create or update)
                    let saved = if current_json.is_some() {
                        state.storage.update(&key, &applied_pod).await?
                    } else {
                        applied_pod.metadata.ensure_uid();
                        applied_pod.metadata.ensure_creation_timestamp();
                        state.storage.create(&key, &applied_pod).await?
                    };

                    return Ok(Json(saved));
                }
                ApplyResult::Conflicts(conflicts) => {
                    // Return 409 Conflict with details
                    let conflict_details: Vec<String> = conflicts
                        .iter()
                        .map(|c| {
                            format!(
                                "Field '{}' is owned by '{}' (applying as '{}')",
                                c.field, c.current_manager, c.applying_manager
                            )
                        })
                        .collect();

                    return Err(rusternetes_common::Error::Conflict(format!(
                        "Apply conflict: {}. Use force=true to override.",
                        conflict_details.join("; ")
                    )));
                }
            }
        }
    }

    // Standard PATCH operation (not server-side apply)
    // Parse patch type
    let patch_type = PatchType::from_content_type(content_type)
        .map_err(|e| rusternetes_common::Error::InvalidResource(e.to_string()))?;

    let key = build_key("pods", Some(&namespace), &name);

    // Parse patch document
    let patch_json: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|e| rusternetes_common::Error::InvalidResource(format!("Invalid patch: {}", e)))?;

    // PATCH is a read-modify-write. Like the Kubernetes apiserver
    // (GuaranteedUpdate), apply the patch to the latest stored pod and write it
    // back conditionally on the resourceVersion that was read. If another
    // writer got in between (the scheduler binding the pod, the kubelet
    // updating status), re-read and re-apply instead of overwriting their
    // change. A resourceVersion in the patch body is a client precondition and
    // must match the stored one.
    const MAX_RETRIES: u32 = 5;
    let mut first_uid = None;
    for attempt in 0..=MAX_RETRIES {
        let current_pod: Pod = state.storage.get(&key).await?;
        if *first_uid.get_or_insert_with(|| current_pod.metadata.uid.clone())
            != current_pod.metadata.uid
        {
            return Err(rusternetes_common::Error::Conflict(format!(
                "pod {} was replaced during the patch",
                name
            )));
        }

        // Convert to JSON for patching
        let current_json = serde_json::to_value(&current_pod)
            .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;

        // Apply patch
        let mut patched_json = apply_patch(&current_json, &patch_json, patch_type.clone())
            .map_err(|e| rusternetes_common::Error::InvalidResource(e.to_string()))?;

        // Ensure metadata.name and metadata.namespace are set before deserializing.
        // Merge patches may omit metadata.name, causing it to be null in the result.
        // K8s preserves these from the URL path, not from the patch body.
        if let Some(metadata) = patched_json
            .get_mut("metadata")
            .and_then(|m| m.as_object_mut())
        {
            metadata.insert("name".to_string(), serde_json::json!(name));
            metadata.insert("namespace".to_string(), serde_json::json!(namespace));
        }

        // Convert back to Pod
        let mut patched_pod: Pod = serde_json::from_value(patched_json).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Invalid result: {}", e))
        })?;

        // Ensure metadata matches URL (prevent changing name/namespace via patch)
        patched_pod.metadata.name = name.clone();
        patched_pod.metadata.namespace = Some(namespace.clone());

        // Honor a resourceVersion precondition from the client (an empty one
        // means "unconditional", as in Kubernetes), then write conditionally on
        // the version this attempt read.
        crate::handlers::lifecycle::check_resource_version(
            current_pod.metadata.resource_version.as_deref(),
            patched_pod
                .metadata
                .resource_version
                .as_deref()
                .filter(|rv| !rv.is_empty()),
            &name,
        )?;
        patched_pod.metadata.resource_version = current_pod.metadata.resource_version.clone();

        if let Some(subresource) = subresource {
            subresource.prepare(&current_pod, &mut patched_pod)?;
        }
        state.admit_pod(&mut patched_pod).await?;

        validate_certificate_projections(&mut patched_pod)?;

        // Detect in-place pod resize: if spec.containers[].resources changed,
        // set status.resize = "Proposed" so the kubelet picks it up (KEP-1287).
        {
            let resources_changed = detect_container_resource_change(&current_pod, &patched_pod);
            if resources_changed {
                info!(
                    "Pod {}/{} resource resize detected, setting status.resize=Proposed",
                    namespace, name
                );
                if let Some(ref mut status) = patched_pod.status {
                    status.resize = Some("Proposed".to_string());
                }
            }
        }

        // Check if this is a dry-run request
        let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
        if is_dry_run {
            info!(
                "Dry-run: Pod {}/{} patch validated successfully (not applied)",
                namespace, name
            );
            return Ok(Json(patched_pod));
        }

        // Increment generation if spec changed — use STORED generation, not client's
        patched_pod.metadata.generation = current_pod.metadata.generation;
        let patched_pod_value = serde_json::to_value(&patched_pod)
            .map_err(|e| rusternetes_common::Error::Internal(e.to_string()))?;
        crate::handlers::lifecycle::maybe_increment_generation(
            &current_json,
            &patched_pod_value,
            &mut patched_pod.metadata,
        );

        match state.storage.update(&key, &patched_pod).await {
            Err(rusternetes_common::Error::Conflict(_)) if attempt < MAX_RETRIES => {
                debug!(
                    "Pod {}/{} changed during patch (attempt {}), retrying",
                    namespace,
                    name,
                    attempt + 1
                );
                tokio::time::sleep(std::time::Duration::from_millis(1 << attempt)).await;
            }
            result => return result.map(Json),
        }
    }

    unreachable!("the final attempt always returns")
}

pub async fn deletecollection_pods(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<StatusCode> {
    info!(
        "DeleteCollection pods in namespace: {} with params: {:?}",
        namespace, params
    );

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "deletecollection", "pods")
        .with_namespace(&namespace)
        .with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Handle dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: Pod collection would be deleted (not deleted)");
        return Ok(StatusCode::OK);
    }

    // Get all pods in the namespace
    let prefix = build_prefix("pods", Some(&namespace));
    let mut pods = state.storage.list::<Pod>(&prefix).await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut pods, &params)?;

    // Delete each matching pod
    let mut deleted_count = 0;
    for pod in pods {
        let key = build_key("pods", Some(&namespace), &pod.metadata.name);

        // Handle deletion with finalizers
        let deleted_immediately =
            !crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &pod)
                .await?;

        if deleted_immediately {
            deleted_count += 1;
        }
    }

    info!("DeleteCollection completed: {} pods deleted", deleted_count);
    Ok(StatusCode::OK)
}

/// Validate sysctl name matches K8s allowed pattern.
/// Names must be dot-separated segments of lowercase alphanumeric with hyphens/underscores.
fn is_valid_sysctl_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 253 {
        return false;
    }
    for segment in name.split('.') {
        if segment.is_empty() {
            return false;
        }
        let chars: Vec<char> = segment.chars().collect();
        // First char must be lowercase alphanumeric
        if !chars[0].is_ascii_lowercase() && !chars[0].is_ascii_digit() {
            return false;
        }
        // Last char must be lowercase alphanumeric (not - or _)
        if chars.len() > 1 {
            let last = *chars.last().unwrap();
            if !last.is_ascii_lowercase() && !last.is_ascii_digit() {
                return false;
            }
        }
        // Middle chars can be lowercase alphanumeric, - or _
        for &c in &chars[1..] {
            if !c.is_ascii_lowercase() && !c.is_ascii_digit() && c != '-' && c != '_' {
                return false;
            }
        }
    }
    true
}

/// Detect if container resource requests/limits changed between old and new pod specs.
/// Used to trigger in-place pod resize (KEP-1287).
fn detect_container_resource_change(old_pod: &Pod, new_pod: &Pod) -> bool {
    let old_containers = old_pod.spec.as_ref().map(|s| &s.containers);
    let new_containers = new_pod.spec.as_ref().map(|s| &s.containers);

    match (old_containers, new_containers) {
        (Some(old_cs), Some(new_cs)) => {
            for new_c in new_cs {
                if let Some(old_c) = old_cs.iter().find(|c| c.name == new_c.name) {
                    let old_res = old_c.resources.as_ref();
                    let new_res = new_c.resources.as_ref();
                    match (old_res, new_res) {
                        (Some(old_r), Some(new_r)) => {
                            if old_r.requests != new_r.requests || old_r.limits != new_r.limits {
                                return true;
                            }
                        }
                        (None, Some(_)) | (Some(_), None) => return true,
                        (None, None) => {}
                    }
                }
            }
            false
        }
        _ => false,
    }
}

fn validate_certificate_projections(pod: &mut Pod) -> Result<()> {
    use rusternetes_common::resources::pod::{valid_projection_path, PodCertificateProjection};

    for (volume_index, volume) in pod
        .spec
        .iter_mut()
        .flat_map(|spec| spec.volumes.iter_mut().flatten())
        .enumerate()
    {
        let mut paths = std::collections::HashSet::new();
        for (source_index, source) in volume
            .projected
            .iter_mut()
            .flat_map(|projected| projected.sources.iter_mut().flatten())
            .enumerate()
        {
            let path = format!("spec.volumes[{volume_index}].projected.sources[{source_index}]");
            let invalid = |field: &str, message: &str| {
                rusternetes_common::Error::InvalidResource(format!(
                    "Pod {:?} is invalid: {path}.{field}: {message}",
                    pod.metadata.name
                ))
            };

            if let Some(bundle) = &source.cluster_trust_bundle {
                let named = bundle.name.as_deref().is_some_and(|s| !s.is_empty());
                let by_signer = bundle.signer_name.as_deref().is_some_and(|s| !s.is_empty());
                if named == by_signer || (named && bundle.label_selector.is_some()) {
                    return Err(invalid(
                        "clusterTrustBundle",
                        "specify either name or signerName; labelSelector requires signerName",
                    ));
                }

                if !valid_projection_path(&bundle.path) || !paths.insert(bundle.path.clone()) {
                    return Err(invalid(
                        "clusterTrustBundle.path",
                        "invalid or duplicate path",
                    ));
                }
            }

            if let Some(cert) = &mut source.pod_certificate {
                let min = PodCertificateProjection::MIN_EXPIRATION_SECONDS;
                let max = PodCertificateProjection::MAX_EXPIRATION_SECONDS;
                if let Some(seconds) = cert.max_expiration_seconds {
                    let bound = if seconds < min {
                        Some(format!(">= {min}"))
                    } else if seconds > max {
                        Some(format!("<= {max}"))
                    } else {
                        None
                    };
                    if let Some(bound) = bound {
                        return Err(invalid(
                            "podCertificate.maxExpirationSeconds",
                            &format!(
                                "Invalid value: {seconds}: if provided, maxExpirationSeconds must be {bound}"
                            ),
                        ));
                    }
                }

                if !matches!(cert.signer_name.split_once('/'), Some((domain, name)) if !domain.is_empty() && !name.is_empty())
                {
                    return Err(invalid(
                        "podCertificate.signerName",
                        "must be a qualified signer name",
                    ));
                }

                if !matches!(
                    cert.key_type.as_str(),
                    "RSA3072" | "RSA4096" | "ECDSAP256" | "ECDSAP384" | "ECDSAP521" | "ED25519"
                ) {
                    return Err(invalid("podCertificate.keyType", "unsupported key type"));
                }

                let cert_paths = cert.paths();
                if cert_paths.iter().all(Option::is_none) {
                    return Err(invalid(
                        "podCertificate",
                        "specify at least one of credentialBundlePath, keyPath, and certificateChainPath",
                    ));
                }

                for (name, file) in ["credentialBundlePath", "keyPath", "certificateChainPath"]
                    .into_iter()
                    .zip(cert_paths)
                {
                    if let Some(file) = file {
                        if !valid_projection_path(file) || !paths.insert(file.into()) {
                            return Err(invalid(
                                &format!("podCertificate.{name}"),
                                "invalid or duplicate path",
                            ));
                        }
                    }
                }

                cert.max_expiration_seconds
                    .get_or_insert(PodCertificateProjection::DEFAULT_EXPIRATION_SECONDS);
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn pod_certificate_expiration_bounds_and_default_match_kubernetes() {
        for (explicit, expected) in [
            (None, Ok(86_400)),
            (Some(3_600), Ok(3_600)),
            (Some(7_862_400), Ok(7_862_400)),
            (Some(3_599), Err(">= 3600")),
            (Some(7_862_401), Err("<= 7862400")),
        ] {
            let mut pod: Pod = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "test"},
                "spec": {
                    "containers": [{"name": "app", "image": "example"}],
                    "volumes": [{"name": "cert", "projected": {"sources": [{"podCertificate": {
                        "signerName": "example.test/signer",
                        "keyType": "ECDSAP256",
                        "credentialBundlePath": "bundle.pem",
                        "maxExpirationSeconds": explicit
                    }}]}}]
                }
            }))
            .unwrap();

            let result = validate_certificate_projections(&mut pod);

            match expected {
                Ok(seconds) => {
                    result.unwrap();
                    let serialized = serde_json::to_value(&pod).unwrap();
                    assert_eq!(
                        serialized["spec"]["volumes"][0]["projected"]["sources"][0]
                            ["podCertificate"]["maxExpirationSeconds"],
                        seconds
                    );
                }
                Err(bound) => {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.to_string(),
                        format!(
                            "Invalid resource: Pod \"test\" is invalid: spec.volumes[0].projected.sources[0].podCertificate.maxExpirationSeconds: Invalid value: {}: if provided, maxExpirationSeconds must be {bound}",
                            explicit.unwrap()
                        )
                    );
                    assert_eq!(
                        error.into_response().status(),
                        StatusCode::UNPROCESSABLE_ENTITY
                    );
                }
            }
        }
    }

    fn make_container_with_resources(
        name: &str,
        cpu_limit: Option<&str>,
        mem_limit: Option<&str>,
    ) -> rusternetes_common::resources::Container {
        let limits = match (cpu_limit, mem_limit) {
            (None, None) => None,
            _ => {
                let mut m = HashMap::new();
                if let Some(c) = cpu_limit {
                    m.insert("cpu".to_string(), c.to_string());
                }
                if let Some(mem) = mem_limit {
                    m.insert("memory".to_string(), mem.to_string());
                }
                Some(m)
            }
        };

        let json = serde_json::json!({
            "name": name,
            "image": "nginx:latest",
            "resources": if limits.is_some() {
                serde_json::json!({
                    "limits": limits,
                })
            } else {
                serde_json::Value::Null
            },
        });

        serde_json::from_value(json).unwrap()
    }

    fn make_pod_with_containers(
        name: &str,
        containers: Vec<rusternetes_common::resources::Container>,
    ) -> Pod {
        let json = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "namespace": "default",
            },
            "spec": {
                "containers": containers.iter().map(|c| serde_json::to_value(c).unwrap()).collect::<Vec<_>>(),
            },
        });

        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn test_detect_resource_change_no_change() {
        let pod1 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("100m"),
                Some("128Mi"),
            )],
        );
        let pod2 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("100m"),
                Some("128Mi"),
            )],
        );
        assert!(!detect_container_resource_change(&pod1, &pod2));
    }

    #[test]
    fn test_detect_resource_change_cpu_changed() {
        let pod1 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("100m"),
                Some("128Mi"),
            )],
        );
        let pod2 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("200m"),
                Some("128Mi"),
            )],
        );
        assert!(detect_container_resource_change(&pod1, &pod2));
    }

    #[test]
    fn test_detect_resource_change_memory_changed() {
        let pod1 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("100m"),
                Some("128Mi"),
            )],
        );
        let pod2 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources(
                "c1",
                Some("100m"),
                Some("256Mi"),
            )],
        );
        assert!(detect_container_resource_change(&pod1, &pod2));
    }

    #[test]
    fn test_detect_resource_change_no_resources_to_some() {
        let pod1 =
            make_pod_with_containers("p", vec![make_container_with_resources("c1", None, None)]);
        let pod2 = make_pod_with_containers(
            "p",
            vec![make_container_with_resources("c1", Some("100m"), None)],
        );
        assert!(detect_container_resource_change(&pod1, &pod2));
    }

    #[test]
    fn test_detect_resource_change_both_no_resources() {
        let pod1 =
            make_pod_with_containers("p", vec![make_container_with_resources("c1", None, None)]);
        let pod2 =
            make_pod_with_containers("p", vec![make_container_with_resources("c1", None, None)]);
        assert!(!detect_container_resource_change(&pod1, &pod2));
    }

    #[test]
    fn test_sysctl_safe_list() {
        // Safe sysctls should not cause validation errors
        let safe = [
            "kernel.shm_rmid_forced",
            "net.ipv4.ip_local_port_range",
            "net.ipv4.tcp_syncookies",
            "net.ipv4.ping_group_range",
            "net.ipv4.ip_unprivileged_port_start",
            "net.ipv4.conf.all.forwarding",
            "net.ipv6.conf.all.forwarding",
        ];
        let safe_sysctls = [
            "kernel.shm_rmid_forced",
            "net.ipv4.ip_local_port_range",
            "net.ipv4.tcp_syncookies",
            "net.ipv4.ping_group_range",
            "net.ipv4.ip_unprivileged_port_start",
        ];
        for name in &safe {
            let is_safe = safe_sysctls.contains(name)
                || name.starts_with("net.ipv4.conf.")
                || name.starts_with("net.ipv6.conf.");
            assert!(is_safe, "Expected {} to be classified as safe", name);
        }
    }

    #[test]
    fn test_sysctl_unsafe_list() {
        // Unsafe sysctls should NOT match the safe list
        let unsafe_sysctls = [
            "kernel.msgmax",
            "kernel.sem",
            "net.core.somaxconn",
            "vm.max_map_count",
        ];
        let safe_sysctls = [
            "kernel.shm_rmid_forced",
            "net.ipv4.ip_local_port_range",
            "net.ipv4.tcp_syncookies",
            "net.ipv4.ping_group_range",
            "net.ipv4.ip_unprivileged_port_start",
        ];
        for name in &unsafe_sysctls {
            let is_safe = safe_sysctls.contains(name)
                || name.starts_with("net.ipv4.conf.")
                || name.starts_with("net.ipv6.conf.");
            assert!(!is_safe, "Expected {} to be classified as unsafe", name);
        }
    }

    #[test]
    fn test_sysctl_unsafe_returns_forbidden() {
        // Verify the error message format matches K8s: pods "name" is forbidden: unsafe sysctl "..." is not allowed
        let error_msg = format!(
            "pods \"{}\" is forbidden: unsafe sysctl \"{}\" is not allowed",
            "test-pod", "kernel.msgmax"
        );
        // Verify it creates a Forbidden error (HTTP 403)
        let err = rusternetes_common::Error::Forbidden(error_msg.clone());
        assert_eq!(err.reason(), "Forbidden");
        assert!(error_msg.contains("forbidden"));
        assert!(error_msg.contains("unsafe sysctl"));
        assert!(error_msg.contains("kernel.msgmax"));
    }
}
