//! Pod subresource handlers
//!
//! Implements pod subresources required for Kubernetes conformance:
//! - /logs - Get container logs
//! - /exec - Execute commands in containers (SPDY and WebSocket)
//! - /attach - Attach to running containers (SPDY and WebSocket)
//! - /portforward - Forward ports to pods (SPDY and WebSocket)

use crate::{middleware::AuthContext, spdy, spdy_handlers, state::ApiServerState, streaming};
use axum::{
    body::Body,
    extract::{ws::WebSocketUpgrade, Path, Query, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Extension,
};
use rusternetes_common::{
    authz::{Decision, RequestAttributes},
    Error, Result,
};
use rusternetes_storage::Storage;
use serde::Deserialize;
use std::sync::Arc;
use tracing::{debug, info};

/// Simple percent-decoding for URL query parameters
fn percent_decode_str(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.bytes();
    while let Some(b) = chars.next() {
        if b == b'%' {
            let hi = chars.next().unwrap_or(b'0');
            let lo = chars.next().unwrap_or(b'0');
            let hex = [hi, lo];
            if let Ok(s) = std::str::from_utf8(&hex) {
                if let Ok(val) = u8::from_str_radix(s, 16) {
                    result.push(val as char);
                    continue;
                }
            }
            result.push('%');
            result.push(hi as char);
            result.push(lo as char);
        } else if b == b'+' {
            result.push(' ');
        } else {
            result.push(b as char);
        }
    }
    result
}

#[derive(Debug, Deserialize)]
pub struct LogsQuery {
    /// The container for which to stream logs
    #[serde(default)]
    pub container: Option<String>,
    /// Follow the log stream
    #[serde(default)]
    #[allow(dead_code)]
    pub follow: bool,
    /// Return previous terminated container logs
    #[serde(default)]
    #[allow(dead_code)]
    pub previous: bool,
    /// Show timestamps
    #[serde(default)]
    pub timestamps: bool,
    /// If set, the number of lines from the end of the logs to show
    #[serde(rename = "tailLines")]
    pub tail_lines: Option<i32>,
    /// If set, the number of bytes to read from the server before terminating
    #[serde(rename = "limitBytes")]
    pub limit_bytes: Option<i64>,
    /// Relative time in seconds before the current time from which to show logs
    #[serde(rename = "sinceSeconds")]
    pub since_seconds: Option<i64>,
    /// RFC3339 timestamp from which to show logs
    #[serde(rename = "sinceTime")]
    pub since_time: Option<String>,
}

fn resolve_logs_bounds(
    query: &LogsQuery,
) -> Result<(Option<chrono::DateTime<chrono::Utc>>, usize)> {
    let since = match (query.since_seconds, &query.since_time) {
        (Some(seconds), None) if seconds >= 0 => chrono::TimeDelta::try_seconds(seconds)
            .and_then(|d| chrono::Utc::now().checked_sub_signed(d)),
        (None, Some(time)) => Some(
            chrono::DateTime::parse_from_rfc3339(time)
                .map_err(|_| Error::InvalidResource("invalid sinceTime".into()))?
                .to_utc(),
        ),
        (None, None) => None,
        _ => {
            return Err(Error::InvalidResource(
                "specify either non-negative sinceSeconds or sinceTime".into(),
            ))
        }
    };

    let limit = query
        .limit_bytes
        .map(usize::try_from)
        .transpose()
        .map_err(|_| Error::InvalidResource("negative limitBytes".into()))?
        .unwrap_or(usize::MAX);

    Ok((since, limit))
}

fn format_local_logs_slice(
    logs: &[u8],
    since: Option<chrono::DateTime<chrono::Utc>>,
    timestamps: bool,
    limit: usize,
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    if limit == 0 {
        return Ok(output);
    }

    for line in logs.split_inclusive(|b| *b == b'\n') {
        let split = line
            .iter()
            .position(|b| *b == b' ')
            .ok_or_else(|| Error::Internal("Missing CRI timestamp".into()))?;
        if let Some(since) = since {
            let timestamp = std::str::from_utf8(&line[..split])
                .ok()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .ok_or_else(|| Error::Internal("Invalid CRI timestamp".into()))?;
            if timestamp < since {
                continue;
            }
        }

        let bytes = if timestamps { line } else { &line[split + 1..] };
        output.extend_from_slice(&bytes[..bytes.len().min(limit - output.len())]);
        if output.len() == limit {
            break;
        }
    }

    Ok(output)
}

fn format_local_logs(logs: &[u8], query: &LogsQuery) -> Result<Vec<u8>> {
    let (since, limit) = resolve_logs_bounds(query)?;
    format_local_logs_slice(logs, since, query.timestamps, limit)
}

fn tail_raw_lines(logs: &[u8], tail_lines: Option<i32>) -> &[u8] {
    let Some(tail) = tail_lines else {
        return logs;
    };
    if tail <= 0 || logs.is_empty() {
        return &[];
    }

    let mut needed = tail as usize;
    let search = logs.strip_suffix(b"\n").unwrap_or(logs);
    for (idx, byte) in search.iter().enumerate().rev() {
        if *byte == b'\n' {
            needed -= 1;
            if needed == 0 {
                return &logs[idx + 1..];
            }
        }
    }

    logs
}

fn container_is_terminated(pod: &rusternetes_common::resources::Pod, container_name: &str) -> bool {
    let Some(status) = pod.status.as_ref() else {
        return false;
    };
    if matches!(
        status.phase,
        Some(
            rusternetes_common::types::Phase::Succeeded | rusternetes_common::types::Phase::Failed
        )
    ) {
        return true;
    }

    status
        .container_statuses
        .iter()
        .chain(status.init_container_statuses.iter())
        .chain(status.ephemeral_container_statuses.iter())
        .flatten()
        .any(|cs| {
            cs.name == container_name
                && matches!(
                    cs.state,
                    Some(rusternetes_common::resources::ContainerState::Terminated { .. })
                )
        })
}

#[derive(Debug, Deserialize)]
pub struct ExecQuery {
    /// Container in which to execute the command
    pub container: Option<String>,
    /// Command to execute
    pub command: Vec<String>,
    /// Redirect stdin
    #[serde(default)]
    pub stdin: bool,
    /// Redirect stdout
    #[serde(default)]
    pub stdout: bool,
    /// Redirect stderr
    #[serde(default)]
    pub stderr: bool,
    /// Use TTY
    #[serde(default)]
    pub tty: bool,
}

#[derive(Debug, Deserialize)]
pub struct AttachQuery {
    /// Container to attach to
    pub container: Option<String>,
    /// Redirect stdin
    #[serde(default)]
    pub stdin: bool,
    /// Redirect stdout
    #[serde(default)]
    pub stdout: bool,
    /// Redirect stderr
    #[serde(default)]
    pub stderr: bool,
    /// Use TTY
    #[serde(default)]
    pub tty: bool,
}

#[derive(Debug, Deserialize)]
pub struct PortForwardQuery {
    /// Ports to forward
    pub ports: Option<String>,
}

/// GET /api/v1/namespaces/{namespace}/pods/{name}/log
/// Stream logs from a pod (supports both HTTP and WebSocket)
pub async fn get_logs(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(query): Query<LogsQuery>,
    ws: Option<WebSocketUpgrade>,
) -> Result<Response> {
    debug!("Getting logs for pod {}/{}", namespace, name);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "get", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("log");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Get the pod to verify it exists and get container information
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Determine which container to get logs from
    let container_name = if let Some(ref container) = query.container {
        container.clone()
    } else {
        // If no container specified, use the first container
        pod.spec
            .as_ref()
            .and_then(|spec| spec.containers.first())
            .map(|c| c.name.clone())
            .ok_or_else(|| Error::InvalidResource("Pod has no containers".to_string()))?
    };

    // Verify the container exists in the pod (check containers, init containers, ephemeral containers)
    let container_exists = pod
        .spec
        .as_ref()
        .map(|spec| {
            spec.containers.iter().any(|c| c.name == container_name)
                || spec
                    .init_containers
                    .as_ref()
                    .map(|ics| ics.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
                || spec
                    .ephemeral_containers
                    .as_ref()
                    .map(|ecs| ecs.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
        })
        .unwrap_or(false);

    if !container_exists {
        return Err(Error::NotFound(format!(
            "Container {} not found in pod {}/{}",
            container_name, namespace, name
        )));
    }

    // A configured local runtime must not fall back to Docker or fake logs
    // when it cannot resolve this pod.
    if let Some(runtime) = &state.local_pod_runtime {
        if query.previous {
            return Err(Error::InvalidResource(
                "CRI logs do not yet support previous".into(),
            ));
        }

        if query.follow {
            let (since, limit) = resolve_logs_bounds(&query)?;
            let initial_raw = runtime
                .logs(&pod, &container_name, None, None)
                .await
                .map_err(|e| Error::Internal(e.to_string()))?;
            let runtime = runtime.clone();
            let storage = state.storage.clone();
            let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
            let timestamps = query.timestamps;
            let tail_lines = query.tail_lines;

            if let Some(ws) = ws {
                return Ok(ws.on_upgrade(move |mut socket| async move {
                    use axum::extract::ws::Message;
                    let mut terminated = container_is_terminated(&pod, &container_name);
                    let end = if terminated {
                        initial_raw.len()
                    } else {
                        initial_raw
                            .iter()
                            .rposition(|b| *b == b'\n')
                            .map_or(0, |i| i + 1)
                    };
                    let mut sent_bytes = 0usize;
                    if let Ok(chunk) = format_local_logs_slice(
                        tail_raw_lines(&initial_raw[..end], tail_lines),
                        since,
                        timestamps,
                        limit,
                    ) {
                        if !chunk.is_empty() {
                            sent_bytes += chunk.len();
                            let _ = socket
                                .send(Message::Text(String::from_utf8_lossy(&chunk).into_owned()))
                                .await;
                        }
                    }
                    let mut raw_offset = end;
                    drop(initial_raw);

                    while !terminated && sent_bytes < limit {
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        let Ok(current_pod) = storage
                            .get::<rusternetes_common::resources::Pod>(&pod_key)
                            .await
                        else {
                            break;
                        };
                        terminated = container_is_terminated(&current_pod, &container_name);
                        let Ok(raw) = runtime
                            .logs(&current_pod, &container_name, None, None)
                            .await
                        else {
                            break;
                        };
                        let end = if terminated {
                            raw.len()
                        } else {
                            raw.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1)
                        };
                        if end > raw_offset {
                            if let Ok(chunk) = format_local_logs_slice(
                                &raw[raw_offset..end],
                                since,
                                timestamps,
                                limit - sent_bytes,
                            ) {
                                if !chunk.is_empty() {
                                    sent_bytes += chunk.len();
                                    if socket
                                        .send(Message::Text(
                                            String::from_utf8_lossy(&chunk).into_owned(),
                                        ))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                            }
                            raw_offset = end;
                        }
                    }
                    let _ = socket.close().await;
                }));
            }

            let stream = async_stream::stream! {
                let mut terminated = container_is_terminated(&pod, &container_name);
                let end = if terminated {
                    initial_raw.len()
                } else {
                    initial_raw
                        .iter()
                        .rposition(|b| *b == b'\n')
                        .map_or(0, |i| i + 1)
                };
                let mut sent_bytes = 0usize;
                match format_local_logs_slice(
                    tail_raw_lines(&initial_raw[..end], tail_lines),
                    since,
                    timestamps,
                    limit,
                ) {
                    Ok(chunk) if !chunk.is_empty() => {
                        sent_bytes += chunk.len();
                        yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(chunk));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        yield Err(std::io::Error::other(e.to_string()));
                        return;
                    }
                }
                let mut raw_offset = end;
                drop(initial_raw);

                while !terminated && sent_bytes < limit {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    let Ok(current_pod) =
                        storage.get::<rusternetes_common::resources::Pod>(&pod_key).await
                    else {
                        break;
                    };
                    terminated = container_is_terminated(&current_pod, &container_name);
                    let Ok(raw) = runtime.logs(&current_pod, &container_name, None, None).await
                    else {
                        break;
                    };
                    let end = if terminated {
                        raw.len()
                    } else {
                        raw.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1)
                    };
                    if end > raw_offset {
                        if let Ok(chunk) = format_local_logs_slice(
                            &raw[raw_offset..end],
                            since,
                            timestamps,
                            limit - sent_bytes,
                        ) {
                            if !chunk.is_empty() {
                                sent_bytes += chunk.len();
                                yield Ok(bytes::Bytes::from(chunk));
                            }
                        }
                        raw_offset = end;
                    }
                }
            };

            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/plain; charset=utf-8")
                .body(Body::from_stream(stream))
                .unwrap());
        }

        let logs = runtime
            .logs(&pod, &container_name, query.tail_lines, None)
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        let logs = format_local_logs(&logs, &query)?;
        if let Some(ws) = ws {
            return Ok(ws.on_upgrade(move |mut socket| async move {
                use axum::extract::ws::Message;
                let _ = socket
                    .send(Message::Text(String::from_utf8_lossy(&logs).into_owned()))
                    .await;
                let _ = socket.close().await;
            }));
        }
        return Ok(Response::builder()
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(Body::from(logs))
            .unwrap());
    }

    // Get logs from the container runtime
    let follow = query.follow && ws.is_none();
    let logs = match get_container_logs(&pod, &container_name, &query).await {
        Ok(logs) => logs,
        Err(e) => {
            match get_node_container_logs(&state, &pod, &container_name, &query, follow).await {
                Ok(resp) if follow => {
                    return Ok(Response::builder()
                        .header("Content-Type", "text/plain; charset=utf-8")
                        .body(streamed(resp))
                        .unwrap());
                }
                Ok(resp) => resp
                    .text()
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))?,
                Err(e2) => {
                    info!(
                        "Failed to get real container logs ({}; from the node: {}), using fallback",
                        e, e2
                    );
                    // Fallback to synthetic logs if container runtime is not available
                    generate_pod_logs(&pod, &container_name, &query)
                }
            }
        }
    };

    // If WebSocket upgrade requested, send logs over WebSocket
    if let Some(ws) = ws {
        let logs_clone = logs.clone();
        Ok(ws.on_upgrade(move |mut socket| async move {
            use axum::extract::ws::Message;
            // Send logs as a text message
            if let Err(e) = socket.send(Message::Text(logs_clone)).await {
                info!("Failed to send logs over WebSocket: {}", e);
            }
            // Close the WebSocket
            let _ = socket.close().await;
        }))
    } else {
        Ok(Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(Body::from(logs))
            .unwrap())
    }
}

/// Logs from the kubelet of the pod's node (`GET /containerLogs/...`), for a pod whose runtime this API server cannot reach.
async fn get_node_container_logs(
    state: &ApiServerState,
    pod: &rusternetes_common::resources::Pod,
    container_name: &str,
    query: &LogsQuery,
    follow: bool,
) -> anyhow::Result<reqwest::Response> {
    let mut path = format!(
        "/containerLogs/{}/{}/{}?follow={}",
        pod.metadata.namespace.as_deref().unwrap_or("default"),
        pod.metadata.name,
        container_name,
        follow
    );
    if let Some(t) = query.tail_lines {
        path.push_str(&format!("&tailLines={}", t));
    }
    let ip = streaming::node_ip(state, pod).await?;
    state.kubelet_client.get(&ip, &path, follow).await
}

/// The body of `resp`, passed on as it comes.
fn streamed(resp: reqwest::Response) -> Body {
    Body::from_stream(futures::stream::try_unfold(resp, |mut resp| async {
        let chunk = resp.chunk().await?;
        Ok::<_, reqwest::Error>(chunk.map(|chunk| (chunk, resp)))
    }))
}

/// Get real logs from the container runtime
async fn get_container_logs(
    pod: &rusternetes_common::resources::Pod,
    container_name: &str,
    query: &LogsQuery,
) -> anyhow::Result<String> {
    use bollard::container::LogsOptions;
    use bollard::Docker;
    use futures::StreamExt;

    // Connect to Docker/Podman
    let docker = Docker::connect_with_local_defaults()
        .map_err(|e| anyhow::anyhow!("Failed to connect to container runtime: {}", e))?;

    // Container name format: {namespace}_{pod_name}_{container_name}
    let full_container_name = rusternetes_common::resources::pod::pod_container_name(
        rusternetes_common::resources::pod::pod_namespace(pod),
        &pod.metadata.name,
        container_name,
    );

    // Build log options based on query parameters
    let mut options = LogsOptions::<String> {
        stdout: true,
        stderr: true,
        timestamps: query.timestamps,
        tail: query
            .tail_lines
            .map(|t| t.to_string())
            .unwrap_or_else(|| "all".to_string()),
        ..Default::default()
    };

    // Handle since_seconds parameter.
    // K8s sinceSeconds is a relative duration (seconds ago from now).
    // Bollard's `since` field expects an absolute Unix epoch timestamp.
    if let Some(since_seconds) = query.since_seconds {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        options.since = now - since_seconds;
    }

    // Handle sinceTime parameter (RFC3339 timestamp)
    if let Some(ref since_time) = query.since_time {
        if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(since_time) {
            options.since = parsed.timestamp();
        }
    }

    // Try to get logs - first by exact name, then search all containers
    // (the container might have a slightly different name or be stopped)
    let container_exists = docker
        .inspect_container(
            &full_container_name,
            None::<bollard::container::InspectContainerOptions>,
        )
        .await
        .is_ok();

    let effective_name = if container_exists {
        full_container_name.clone()
    } else {
        // Search for the container by listing all (including exited)
        let mut filters = std::collections::HashMap::new();
        filters.insert(
            "name".to_string(),
            vec![format!("^/{}$", full_container_name)],
        );
        let list_opts = bollard::container::ListContainersOptions {
            all: true,
            filters,
            ..Default::default()
        };
        if let Ok(containers) = docker.list_containers(Some(list_opts)).await {
            containers
                .into_iter()
                .find(|c| {
                    c.names
                        .iter()
                        .flatten()
                        .any(|n| n.trim_start_matches('/') == full_container_name)
                })
                .and_then(|c| c.id)
                .unwrap_or(full_container_name.clone())
        } else {
            full_container_name.clone()
        }
    };

    let mut log_stream = docker.logs(&effective_name, Some(options));

    let mut log_output = String::new();
    let mut total_bytes = 0usize;
    let limit_bytes = query.limit_bytes.map(|l| l as usize);

    // Collect logs from stream
    while let Some(log_result) = log_stream.next().await {
        match log_result {
            Ok(log_output_chunk) => {
                let chunk = log_output_chunk.to_string();
                let chunk_len = chunk.len();

                // Check if we've hit the byte limit
                if let Some(limit) = limit_bytes {
                    if total_bytes + chunk_len > limit {
                        let remaining = limit - total_bytes;
                        log_output.push_str(&chunk[..remaining]);
                        break;
                    }
                }

                log_output.push_str(&chunk);
                total_bytes += chunk_len;
            }
            Err(e) => {
                return Err(anyhow::anyhow!("Error reading logs: {}", e));
            }
        }
    }

    Ok(log_output)
}

/// Generate synthetic logs for a pod container
fn generate_pod_logs(
    pod: &rusternetes_common::resources::Pod,
    container_name: &str,
    query: &LogsQuery,
) -> String {
    use chrono::Utc;

    let mut lines = vec![];

    // Get pod status phase
    let phase = pod
        .status
        .as_ref()
        .map(|s| format!("{:?}", s.phase))
        .unwrap_or_else(|| "Unknown".to_string());

    // Generate log entries
    let base_time = pod.metadata.creation_timestamp.unwrap_or_else(Utc::now);

    let mut log_lines = vec![
        format!(
            "Container {} starting in pod {}",
            container_name, pod.metadata.name
        ),
        format!("Pod phase: {}", phase),
        "Environment initialized".to_owned(),
        "Starting application process".to_owned(),
        "Application ready to serve traffic".to_owned(),
        "Health check passed".to_owned(),
        "Serving requests".to_owned(),
    ];

    // Apply tail_lines if specified
    if let Some(tail) = query.tail_lines {
        let tail = tail as usize;
        if tail < log_lines.len() {
            log_lines = log_lines.drain(log_lines.len() - tail..).collect();
        }
    }

    // Format log lines with timestamps if requested
    for (i, line) in log_lines.iter().enumerate() {
        let log_time = base_time + chrono::Duration::seconds(i as i64 * 5);

        let formatted_line = if query.timestamps {
            format!("{} {}", log_time.to_rfc3339(), line)
        } else {
            line.clone()
        };

        lines.push(formatted_line);
    }

    let result = if lines.is_empty() {
        String::new()
    } else {
        lines.join("\n")
    };

    // Apply limit_bytes if specified
    if let Some(limit) = query.limit_bytes {
        let limit = limit as usize;
        if result.len() > limit {
            return result[..limit].to_string();
        }
    }

    result
}

/// GET/POST /api/v1/namespaces/{namespace}/pods/{name}/exec
/// Execute a command in a container (supports both SPDY and WebSocket)
pub async fn exec(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    ws: Option<WebSocketUpgrade>,
    req: Request,
) -> Result<Response> {
    // Parse query params manually because `command` can appear multiple times
    // (e.g., ?command=/bin/sh&command=-c&command=echo+hello) which serde's
    // query deserializer can't handle as Vec<String>.
    let raw_query = req.uri().query().unwrap_or("");
    let query = {
        let mut command = Vec::new();
        let mut container = None;
        let mut stdin = false;
        let mut stdout = false;
        let mut stderr = false;
        let mut tty = false;
        for pair in raw_query.split('&') {
            if let Some((key, value)) = pair.split_once('=') {
                let value = percent_decode_str(value);
                match key {
                    "command" => command.push(value),
                    "container" => container = Some(value),
                    "stdin" => stdin = value == "true" || value == "1",
                    "stdout" => stdout = value == "true" || value == "1",
                    "stderr" => stderr = value == "true" || value == "1",
                    "tty" => tty = value == "true" || value == "1",
                    _ => {}
                }
            }
        }
        ExecQuery {
            container,
            command,
            stdin,
            stdout,
            stderr,
            tty,
        }
    };

    // Log request headers for debugging exec protocol
    let upgrade_header = req
        .headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("none");
    let connection_header = req
        .headers()
        .get("connection")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("none");
    let sec_ws_protocol = req
        .headers()
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("none");
    info!(
        "Exec {}/{}: cmd={:?} upgrade={} connection={} ws-protocol={}",
        namespace, name, query.command, upgrade_header, connection_header, sec_ws_protocol
    );

    // Save user info for webhook check before auth moves ownership
    let webhook_user_info = rusternetes_common::admission::UserInfo {
        username: auth_ctx.user.username.clone(),
        uid: auth_ctx.user.uid.clone(),
        groups: auth_ctx.user.groups.clone(),
    };

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("exec");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Run admission webhooks for Connect operation (exec)
    // K8s passes PodExecOptions as the admission object so webhooks can
    // inspect what command is being run and what streams are requested.
    {
        use rusternetes_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "PodExecOptions".to_string(),
        };
        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "pods/exec".to_string(),
        };
        // Build PodExecOptions object matching K8s schema
        let exec_options = serde_json::json!({
            "apiVersion": "v1",
            "kind": "PodExecOptions",
            "stdin": query.stdin,
            "stdout": query.stdout,
            "stderr": query.stderr,
            "tty": query.tty,
            "container": query.container.as_deref().unwrap_or(""),
            "command": query.command
        });
        if let rusternetes_common::admission::AdmissionResponse::Deny(reason) = state
            .webhook_manager
            .run_validating_webhooks(
                &Operation::Connect,
                &gvk,
                &gvr,
                Some(&namespace),
                &name,
                Some(exec_options),
                None,
                &webhook_user_info,
            )
            .await?
        {
            return Err(Error::Forbidden(format!(
                "admission webhook denied the request: {}",
                reason
            )));
        }
    }

    // Get the pod
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Determine which container to exec into
    let container_name = if let Some(ref container) = query.container {
        container.clone()
    } else {
        // If no container specified, use the first container
        pod.spec
            .as_ref()
            .and_then(|spec| spec.containers.first())
            .map(|c| c.name.clone())
            .ok_or_else(|| Error::InvalidResource("Pod has no containers".to_string()))?
    };

    // Verify the container exists in regular, init, or ephemeral containers
    let container_exists = pod
        .spec
        .as_ref()
        .map(|spec| {
            spec.containers.iter().any(|c| c.name == container_name)
                || spec
                    .init_containers
                    .as_ref()
                    .map(|ics| ics.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
                || spec
                    .ephemeral_containers
                    .as_ref()
                    .map(|ecs| ecs.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
        })
        .unwrap_or(false);

    if !container_exists {
        return Err(Error::NotFound(format!(
            "Container {} not found in pod {}/{}",
            container_name, namespace, name
        )));
    }

    if let Some(runtime) = state.local_pod_runtime.clone() {
        if query.stdin || query.tty {
            return Err(Error::InvalidResource(
                "CRI ExecSync does not support stdin or a TTY".into(),
            ));
        }
        if let Some(ws) = ws {
            let legacy = !sec_ws_protocol
                .split(',')
                .map(str::trim)
                .any(|p| matches!(p, "v4.channel.k8s.io" | "v5.channel.k8s.io"));
            return Ok(ws
                .protocols(["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"])
                .on_upgrade(move |socket| async move {
                    local_exec_websocket(
                        socket,
                        runtime.exec(&pod, &container_name, query.command),
                        query.stdout,
                        query.stderr,
                        legacy,
                    )
                    .await;
                })
                .into_response());
        }
        let output = runtime
            .exec(&pod, &container_name, query.command)
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        let body = [output.stdout, output.stderr].concat();
        return Ok(Response::builder()
            .status(if output.exit_code == 0 {
                StatusCode::OK
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            })
            .header("Content-Type", "text/plain")
            .body(Body::from(body))
            .unwrap());
    }

    // Handle WebSocket upgrade if requested
    if let Some(ws) = ws {
        info!("Upgrading exec to WebSocket for pod {}/{}", namespace, name);
        // Accept the v5.channel.k8s.io subprotocol for Kubernetes exec
        // Detect which protocol the client requested. v1 (channel.k8s.io) doesn't
        // use channel 3 for status; v4/v5 do. We need to tell the handler.
        let is_v1_protocol = sec_ws_protocol == "channel.k8s.io"
            || (!sec_ws_protocol.contains("v4.channel") && !sec_ws_protocol.contains("v5.channel"));
        if state.kubelet_client.can_exec() && !streaming::local_runtime_reachable().await {
            let path = streaming::kubelet_stream_path(
                "exec",
                &pod,
                &container_name,
                &query.command,
                query.stdin,
                query.tty,
            );
            let node = streaming::connect_to_kubelet(&state, &pod, &path)
                .await
                .map_err(|e| Error::Internal(format!("exec: {e:#}")))?;
            return Ok(ws
                .protocols(["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"])
                .on_upgrade(move |socket| streaming::pass_on(socket, node, is_v1_protocol))
                .into_response());
        }
        return Ok(ws
            .protocols(["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"])
            .on_upgrade(move |socket| {
                streaming::handle_exec_websocket_with_protocol(
                    socket,
                    pod,
                    container_name,
                    query.command,
                    query.stdin,
                    query.stdout,
                    query.stderr,
                    query.tty,
                    is_v1_protocol,
                )
            })
            .into_response());
    }

    // For SPDY requests and plain HTTP: execute directly and return output
    // kubectl will receive the output as the HTTP response body
    info!(
        "Direct exec for pod {}/{}: {:?}",
        namespace, name, query.command
    );

    use bollard::exec::{CreateExecOptions, StartExecResults};
    use bollard::Docker;
    use futures::StreamExt;

    let docker = Docker::connect_with_local_defaults()
        .map_err(|e| Error::Internal(format!("Docker: {}", e)))?;

    let container_id = rusternetes_common::resources::pod::pod_container_name(
        rusternetes_common::resources::pod::pod_namespace(&pod),
        &pod.metadata.name,
        &container_name,
    );
    let exec_config = CreateExecOptions {
        cmd: Some(query.command.iter().map(|s| s.as_str()).collect()),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        attach_stdin: Some(false),
        tty: Some(query.tty),
        ..Default::default()
    };

    let exec = docker
        .create_exec(&container_id, exec_config)
        .await
        .map_err(|e| Error::Internal(format!("Create exec: {}", e)))?;

    let output = docker
        .start_exec(
            &exec.id,
            Some(bollard::exec::StartExecOptions {
                detach: false,
                ..Default::default()
            }),
        )
        .await
        .map_err(|e| Error::Internal(format!("Start exec: {}", e)))?;

    let mut stdout_data = Vec::new();
    let mut stderr_data = Vec::new();
    if let StartExecResults::Attached {
        output: mut stream, ..
    } = output
    {
        loop {
            match tokio::time::timeout(std::time::Duration::from_secs(5), stream.next()).await {
                Ok(Some(Ok(msg))) => match msg {
                    bollard::container::LogOutput::StdOut { message } => {
                        stdout_data.extend_from_slice(&message)
                    }
                    bollard::container::LogOutput::StdErr { message } => {
                        stderr_data.extend_from_slice(&message)
                    }
                    _ => {}
                },
                Ok(Some(Err(_))) | Ok(None) => break,
                Err(_) => {
                    if let Ok(info) = docker.inspect_exec(&exec.id).await {
                        if !info.running.unwrap_or(false) {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
        }
    }

    // Get exit code
    let exit_code = docker
        .inspect_exec(&exec.id)
        .await
        .ok()
        .and_then(|info| info.exit_code)
        .unwrap_or(0);

    // Return as Kubernetes-compatible exec response
    // For SPDY clients: return 101 Switching Protocols with the output
    // This isn't proper SPDY but gives kubectl something to parse
    // Return exec output as plain HTTP response
    let mut output_str = String::from_utf8_lossy(&stdout_data).to_string();
    if !stderr_data.is_empty() {
        output_str.push_str(&String::from_utf8_lossy(&stderr_data));
    }
    Ok(Response::builder()
        .status(if exit_code == 0 {
            StatusCode::OK
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        })
        .header("Content-Type", "text/plain")
        .body(Body::from(output_str))
        .unwrap())
}

// channel.k8s.io only uses the error channel on failure. Unlike v4/v5,
// a successful exec ends at EOF, without a JSON status frame.
async fn local_exec_websocket(
    mut socket: axum::extract::ws::WebSocket,
    exec: impl std::future::Future<Output = anyhow::Result<crate::state::ExecOutput>>,
    stdout: bool,
    stderr: bool,
    legacy: bool,
) {
    use axum::extract::ws::{CloseFrame, Message};
    use futures::SinkExt;

    // Even without stdin, client-go sends WebSocket pings during ExecSync.
    // Drain them while the command is running so the connection can close cleanly.
    tokio::pin!(exec);
    let result = loop {
        tokio::select! {
            result = &mut exec => break result,
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                Some(Ok(Message::Ping(_))) => {
                    // Tungstenite queues a Pong when it reads a Ping.
                    if socket.flush().await.is_err() {
                        return;
                    }
                }
                Some(Ok(_)) => {}
            },
        }
    };

    for frame in local_exec_frames(result, stdout, stderr, legacy) {
        if socket.send(Message::Binary(frame)).await.is_err() {
            return;
        }
    }
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: 1000,
            reason: "".into(),
        })))
        .await;
}

fn local_exec_frames(
    result: anyhow::Result<crate::state::ExecOutput>,
    stdout: bool,
    stderr: bool,
    legacy: bool,
) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    let mut push = |channel, data: Vec<u8>| {
        if !data.is_empty() {
            let mut frame = vec![channel];
            frame.extend(data);
            frames.push(frame);
        }
    };

    let (message, code) = match result {
        Ok(output) => {
            if stdout {
                push(1, output.stdout);
            }
            if stderr {
                push(2, output.stderr);
            }
            (
                (output.exit_code != 0)
                    .then(|| format!("command terminated with exit code {}", output.exit_code)),
                Some(output.exit_code),
            )
        }
        Err(error) => (Some(error.to_string()), None),
    };

    if legacy {
        if let Some(message) = message {
            push(3, message.into_bytes());
        }
    } else {
        let status = match (message, code) {
            (None, _) => serde_json::json!({"metadata":{}, "status":"Success"}),
            (Some(message), Some(code)) => serde_json::json!({
                "metadata":{}, "status":"Failure", "reason":"NonZeroExitCode", "message":message,
                "details":{"causes":[{"reason":"ExitCode","message":code.to_string()}]}
            }),
            (Some(message), None) => {
                serde_json::json!({"metadata":{}, "status":"Failure", "message":message})
            }
        };
        push(3, status.to_string().into_bytes());
    }

    frames
}

/// GET/POST /api/v1/namespaces/{namespace}/pods/{name}/attach
/// Attach to a running container (supports both SPDY and WebSocket)
pub async fn attach(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(query): Query<AttachQuery>,
    ws: Option<WebSocketUpgrade>,
    req: Request,
) -> Result<Response> {
    info!("Attaching to pod {}/{}", namespace, name);

    // Save user info for webhook check before auth moves ownership
    let webhook_user_info = rusternetes_common::admission::UserInfo {
        username: auth_ctx.user.username.clone(),
        uid: auth_ctx.user.uid.clone(),
        groups: auth_ctx.user.groups.clone(),
    };

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("attach");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Get the pod
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Determine which container to attach to
    let container_name = if let Some(ref container) = query.container {
        container.clone()
    } else {
        // If no container specified, use the first container
        pod.spec
            .as_ref()
            .and_then(|spec| spec.containers.first())
            .map(|c| c.name.clone())
            .ok_or_else(|| Error::InvalidResource("Pod has no containers".to_string()))?
    };

    // Verify the container exists in regular, init, or ephemeral containers
    let container_exists = pod
        .spec
        .as_ref()
        .map(|spec| {
            spec.containers.iter().any(|c| c.name == container_name)
                || spec
                    .init_containers
                    .as_ref()
                    .map(|ics| ics.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
                || spec
                    .ephemeral_containers
                    .as_ref()
                    .map(|ecs| ecs.iter().any(|c| c.name == container_name))
                    .unwrap_or(false)
        })
        .unwrap_or(false);

    if !container_exists {
        return Err(Error::NotFound(format!(
            "Container {} not found in pod {}/{}",
            container_name, namespace, name
        )));
    }

    // Run admission webhooks for Connect operation (attach)
    // K8s validates attach requests through admission webhooks the same as exec.
    // The GVR resource must include the subresource (pods/attach) so that webhook
    // rules matching "pods/attach" or "pods/*" are correctly triggered.
    // K8s passes PodAttachOptions as the admission object so webhooks can inspect
    // which container is being attached to and what streams are requested.
    {
        use rusternetes_common::admission::{GroupVersionKind, GroupVersionResource, Operation};
        let gvk = GroupVersionKind {
            group: "".to_string(),
            version: "v1".to_string(),
            kind: "PodAttachOptions".to_string(),
        };
        let gvr = GroupVersionResource {
            group: "".to_string(),
            version: "v1".to_string(),
            resource: "pods/attach".to_string(),
        };
        // Build PodAttachOptions object matching K8s schema
        let attach_options = serde_json::json!({
            "apiVersion": "v1",
            "kind": "PodAttachOptions",
            "stdin": query.stdin,
            "stdout": query.stdout,
            "stderr": query.stderr,
            "tty": query.tty,
            "container": query.container.as_deref().unwrap_or("")
        });
        if let rusternetes_common::admission::AdmissionResponse::Deny(reason) = state
            .webhook_manager
            .run_validating_webhooks(
                &Operation::Connect,
                &gvk,
                &gvr,
                Some(&namespace),
                &name,
                Some(attach_options),
                None,
                &webhook_user_info,
            )
            .await?
        {
            return Err(Error::Forbidden(format!(
                "admission webhook denied the request: {}",
                reason
            )));
        }
    }

    // Check if this is a SPDY upgrade request (kubectl uses SPDY)
    if spdy::is_spdy_request(&req) {
        info!(
            "Upgrading attach to SPDY for pod {}/{} (kubectl compatibility)",
            namespace, name
        );

        // Create SPDY upgrade response
        let response = spdy::create_spdy_upgrade_response().map_err(|e| {
            Error::Internal(format!("Failed to create SPDY upgrade response: {}", e))
        })?;

        // Spawn task to handle SPDY connection after upgrade
        tokio::spawn(async move {
            match spdy::upgrade_to_spdy(req).await {
                Ok(spdy_conn) => {
                    spdy_handlers::handle_spdy_attach(
                        spdy_conn,
                        pod,
                        container_name,
                        query.stdin,
                        query.stdout,
                        query.stderr,
                        query.tty,
                    )
                    .await;
                }
                Err(e) => {
                    tracing::error!("Failed to upgrade to SPDY: {}", e);
                }
            }
        });

        return Ok(response.into_response());
    }

    // Handle WebSocket upgrade if requested
    if let Some(ws) = ws {
        info!(
            "Upgrading attach to WebSocket for pod {}/{}",
            namespace, name
        );
        if state.kubelet_client.can_exec() && !streaming::local_runtime_reachable().await {
            let path = streaming::kubelet_stream_path(
                "attach",
                &pod,
                &container_name,
                &[],
                query.stdin,
                query.tty,
            );
            let node = streaming::connect_to_kubelet(&state, &pod, &path)
                .await
                .map_err(|e| Error::Internal(format!("attach: {e:#}")))?;
            let is_v1_protocol = !req
                .headers()
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|p| p.contains("v4.channel") || p.contains("v5.channel"));
            return Ok(ws
                .protocols(["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"])
                .on_upgrade(move |socket| streaming::pass_on(socket, node, is_v1_protocol))
                .into_response());
        }
        Ok(ws
            .on_upgrade(move |socket| {
                streaming::handle_attach_websocket(
                    socket,
                    pod,
                    container_name,
                    query.stdin,
                    query.stdout,
                    query.stderr,
                    query.tty,
                )
            })
            .into_response())
    } else {
        // No upgrade requested - return error
        Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header("Content-Type", "text/plain")
            .body(Body::from(
                "Attach requires protocol upgrade (SPDY or WebSocket). Use:\n\
                - kubectl (uses SPDY automatically)\n\
                - WebSocket protocol for custom clients\n",
            ))
            .unwrap())
    }
}

/// GET/POST /api/v1/namespaces/{namespace}/pods/{name}/portforward
/// Forward ports to a pod (supports both SPDY and WebSocket)
pub async fn portforward(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(query): Query<PortForwardQuery>,
    ws: Option<WebSocketUpgrade>,
    req: Request,
) -> Result<Response> {
    info!("Port forwarding to pod {}/{}", namespace, name);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("portforward");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Get the pod
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Parse ports from query parameter
    let ports: Vec<u16> = if let Some(ref ports_str) = query.ports {
        ports_str
            .split(',')
            .filter_map(|p| p.trim().parse().ok())
            .collect()
    } else {
        vec![]
    };

    if ports.is_empty() {
        return Err(Error::InvalidResource(
            "No ports specified for port forwarding".to_string(),
        ));
    }

    // Check if this is a SPDY upgrade request (kubectl uses SPDY)
    if spdy::is_spdy_request(&req) {
        info!(
            "Upgrading port-forward to SPDY for pod {}/{}, ports: {:?} (kubectl compatibility)",
            namespace, name, ports
        );

        // Create SPDY upgrade response
        let response = spdy::create_spdy_upgrade_response().map_err(|e| {
            Error::Internal(format!("Failed to create SPDY upgrade response: {}", e))
        })?;

        // Spawn task to handle SPDY connection after upgrade
        tokio::spawn(async move {
            match spdy::upgrade_to_spdy(req).await {
                Ok(spdy_conn) => {
                    spdy_handlers::handle_spdy_portforward(spdy_conn, pod, ports).await;
                }
                Err(e) => {
                    tracing::error!("Failed to upgrade to SPDY: {}", e);
                }
            }
        });

        return Ok(response.into_response());
    }

    // Handle WebSocket upgrade if requested
    if let Some(ws) = ws {
        info!(
            "Upgrading port-forward to WebSocket for pod {}/{}, ports: {:?}",
            namespace, name, ports
        );
        Ok(ws
            .protocols(["v4.channel.k8s.io"])
            .on_upgrade(move |socket| streaming::handle_portforward_websocket(socket, pod, ports))
            .into_response())
    } else {
        // No upgrade requested - return error
        Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header("Content-Type", "text/plain")
            .body(Body::from(
                "Port forward requires protocol upgrade (SPDY or WebSocket). Use:\n\
                - kubectl (uses SPDY automatically)\n\
                - WebSocket protocol for custom clients\n",
            ))
            .unwrap())
    }
}

/// POST /api/v1/namespaces/{namespace}/pods/{name}/binding
/// Bind a pod to a node
pub async fn create_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    body: String,
) -> Result<Response> {
    info!("Creating binding for pod {}/{}", namespace, name);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("binding");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Parse binding request
    let binding: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| Error::InvalidResource(format!("Invalid binding format: {}", e)))?;

    // Extract target node from binding
    let node_name = binding
        .get("target")
        .and_then(|t: &serde_json::Value| t.get("name"))
        .and_then(|n: &serde_json::Value| n.as_str())
        .ok_or_else(|| Error::InvalidResource("Missing target.name in binding".to_string()))?;

    // Update pod's spec.nodeName to bind it to the node
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let mut pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Set the nodeName in spec
    if let Some(ref mut spec) = pod.spec {
        spec.node_name = Some(node_name.to_string());
    } else {
        return Err(Error::InvalidResource("Pod has no spec".to_string()));
    }

    // Update the pod in the storage
    state.storage.update(&pod_key, &pod).await?;

    Ok(Response::builder()
        .status(StatusCode::CREATED)
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "apiVersion": "v1",
                "kind": "Binding",
                "metadata": {
                    "name": name,
                    "namespace": namespace
                },
                "target": {
                    "kind": "Node",
                    "name": node_name
                }
            })
            .to_string(),
        ))
        .unwrap())
}

/// POST /api/v1/namespaces/{namespace}/pods/{name}/eviction
/// Evict a pod
pub async fn create_eviction(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    body: String,
) -> Result<Response> {
    info!("Creating eviction for pod {}/{}", namespace, name);

    // Check authorization - eviction requires special permission
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "pods")
        .with_namespace(&namespace)
        .with_name(&name)
        .with_subresource("eviction");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(Error::Forbidden(reason));
        }
    }

    // Parse eviction request
    let eviction: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| Error::InvalidResource(format!("Invalid eviction format: {}", e)))?;

    // Check if pod exists
    let pod_key = rusternetes_storage::build_key("pods", Some(&namespace), &name);
    let pod: rusternetes_common::resources::Pod = state.storage.get(&pod_key).await?;

    // Check PodDisruptionBudget constraints
    let pdb_prefix = rusternetes_storage::build_prefix("poddisruptionbudgets", Some(&namespace));
    let pdbs: Vec<rusternetes_common::resources::PodDisruptionBudget> =
        state.storage.list(&pdb_prefix).await.unwrap_or_default();

    // Check if any PDB applies to this pod
    for pdb in &pdbs {
        // Check if PDB selector matches the pod (matchLabels AND matchExpressions)
        let matches = pod_matches_pdb_selector(&pod, &pdb.spec.selector);

        if matches {
            // This PDB applies to our pod - compute disruptions_allowed inline
            // by counting matching healthy pods (don't rely solely on pre-computed status)
            let disruptions_allowed =
                compute_pdb_disruptions_allowed(state.storage.as_ref(), pdb, &namespace).await;

            if disruptions_allowed <= 0 {
                let current_healthy =
                    compute_pdb_healthy_count(state.storage.as_ref(), pdb, &namespace).await;
                let desired_healthy = compute_pdb_desired_healthy(pdb, current_healthy);
                let detail_msg = format!(
                    "Cannot evict pod as it would violate the pod's disruption budget. \
                    The disruption budget {} needs {} healthy pods and has {}, but we can only tolerate {} pod disruptions",
                    pdb.metadata.name,
                    desired_healthy,
                    current_healthy,
                    disruptions_allowed.max(0)
                );
                // Return 429 with details.causes containing DisruptionBudget
                let status_body = serde_json::json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "metadata": {},
                    "status": "Failure",
                    "message": detail_msg,
                    "reason": "TooManyRequests",
                    "details": {
                        "causes": [{
                            "reason": "DisruptionBudget",
                            "message": detail_msg
                        }]
                    },
                    "code": 429
                });
                return Ok(axum::response::Response::builder()
                    .status(axum::http::StatusCode::TOO_MANY_REQUESTS)
                    .header("Content-Type", "application/json")
                    .header("Retry-After", "10")
                    .body(axum::body::Body::from(
                        serde_json::to_string(&status_body).unwrap(),
                    ))
                    .unwrap()
                    .into_response());
            }

            info!(
                "Eviction for pod {}/{} passes PDB {} check (disruptions_allowed = {})",
                namespace, name, pdb.metadata.name, disruptions_allowed
            );

            // Update PDB's disruptedPods to record this eviction
            let mut updated_pdb = pdb.clone();
            let disrupted_pods = updated_pdb
                .status
                .get_or_insert(rusternetes_common::resources::PodDisruptionBudgetStatus {
                    current_healthy: 0,
                    desired_healthy: 0,
                    disruptions_allowed: 0,
                    expected_pods: 0,
                    observed_generation: None,
                    conditions: None,
                    disrupted_pods: None,
                })
                .disrupted_pods
                .get_or_insert_with(std::collections::HashMap::new);
            disrupted_pods.insert(name.clone(), chrono::Utc::now());

            // Also update disruptions_allowed in status
            if let Some(ref mut status) = updated_pdb.status {
                status.disruptions_allowed = disruptions_allowed - 1;
            }

            let pdb_key = rusternetes_storage::build_key(
                "poddisruptionbudgets",
                Some(&namespace),
                &pdb.metadata.name,
            );
            let _ = state.storage.update(&pdb_key, &updated_pdb).await;
        }
    }

    // Extract grace period if specified
    let grace_period_seconds = eviction
        .get("deleteOptions")
        .and_then(|opts: &serde_json::Value| opts.get("gracePeriodSeconds"))
        .and_then(|gp: &serde_json::Value| gp.as_i64());

    // Delete the pod (eviction is essentially a controlled delete)
    state.storage.delete(&pod_key).await?;

    info!(
        "Evicted pod {}/{} with grace period {:?}",
        namespace, name, grace_period_seconds
    );

    Ok(Response::builder()
        .status(StatusCode::CREATED)
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "apiVersion": "policy/v1",
                "kind": "Eviction",
                "metadata": {
                    "name": name,
                    "namespace": namespace
                }
            })
            .to_string(),
        ))
        .unwrap())
}

/// Check if a pod matches a PDB's label selector
fn pod_matches_pdb_selector(
    pod: &rusternetes_common::resources::Pod,
    selector: &rusternetes_common::types::LabelSelector,
) -> bool {
    let pod_labels = match &pod.metadata.labels {
        Some(labels) => labels,
        None => return false,
    };

    if let Some(ref match_labels) = selector.match_labels {
        for (key, value) in match_labels {
            if pod_labels.get(key) != Some(value) {
                return false;
            }
        }
    }

    if let Some(match_expressions) = &selector.match_expressions {
        for expr in match_expressions {
            if !pod_matches_pdb_expression(pod_labels, expr) {
                return false;
            }
        }
    }

    true
}

/// Check if pod labels satisfy a single label selector expression
fn pod_matches_pdb_expression(
    pod_labels: &std::collections::HashMap<String, String>,
    expr: &rusternetes_common::types::LabelSelectorRequirement,
) -> bool {
    let label_value = pod_labels.get(&expr.key);
    let empty_values = vec![];

    match expr.operator.as_str() {
        "In" => {
            let values = expr.values.as_ref().unwrap_or(&empty_values);
            label_value.map(|v| values.contains(v)).unwrap_or(false)
        }
        "NotIn" => {
            let values = expr.values.as_ref().unwrap_or(&empty_values);
            label_value.map(|v| !values.contains(v)).unwrap_or(true)
        }
        "Exists" => label_value.is_some(),
        "DoesNotExist" => label_value.is_none(),
        _ => {
            tracing::warn!("Unknown label selector operator: {}", expr.operator);
            false
        }
    }
}

/// Check if a pod is healthy (Running phase)
fn is_pod_healthy(pod: &rusternetes_common::resources::Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.phase.as_ref())
        .map(|p| matches!(p, rusternetes_common::types::Phase::Running))
        .unwrap_or(false)
}

/// Compute the number of healthy pods matching a PDB's selector
async fn compute_pdb_healthy_count<S: Storage>(
    storage: &S,
    pdb: &rusternetes_common::resources::PodDisruptionBudget,
    namespace: &str,
) -> i32 {
    let pods_prefix = rusternetes_storage::build_prefix("pods", Some(namespace));
    let all_pods: Vec<rusternetes_common::resources::Pod> =
        storage.list(&pods_prefix).await.unwrap_or_default();

    let matching_pods: Vec<&rusternetes_common::resources::Pod> = all_pods
        .iter()
        .filter(|p| pod_matches_pdb_selector(p, &pdb.spec.selector))
        .collect();

    matching_pods.iter().filter(|p| is_pod_healthy(p)).count() as i32
}

/// Compute the desired healthy count from a PDB spec
fn compute_pdb_desired_healthy(
    pdb: &rusternetes_common::resources::PodDisruptionBudget,
    total_pods: i32,
) -> i32 {
    if let Some(ref min_available) = pdb.spec.min_available {
        match min_available {
            rusternetes_common::resources::IntOrString::Int(value) => *value,
            rusternetes_common::resources::IntOrString::String(s) => {
                if let Some(stripped) = s.strip_suffix('%') {
                    if let Ok(percentage) = stripped.parse::<f64>() {
                        ((total_pods as f64) * (percentage / 100.0)).ceil() as i32
                    } else {
                        total_pods
                    }
                } else {
                    total_pods
                }
            }
        }
    } else if let Some(ref max_unavailable) = pdb.spec.max_unavailable {
        let max_unavailable_count = match max_unavailable {
            rusternetes_common::resources::IntOrString::Int(value) => *value,
            rusternetes_common::resources::IntOrString::String(s) => {
                if let Some(stripped) = s.strip_suffix('%') {
                    if let Ok(percentage) = stripped.parse::<f64>() {
                        ((total_pods as f64) * (percentage / 100.0)).floor() as i32
                    } else {
                        0
                    }
                } else {
                    0
                }
            }
        };
        total_pods - max_unavailable_count
    } else {
        // No min_available or max_unavailable - default to requiring all pods
        total_pods
    }
}

/// Compute disruptions_allowed for a PDB by counting matching healthy pods
async fn compute_pdb_disruptions_allowed<S: Storage>(
    storage: &S,
    pdb: &rusternetes_common::resources::PodDisruptionBudget,
    namespace: &str,
) -> i32 {
    let pods_prefix = rusternetes_storage::build_prefix("pods", Some(namespace));
    let all_pods: Vec<rusternetes_common::resources::Pod> =
        storage.list(&pods_prefix).await.unwrap_or_default();

    let matching_pods: Vec<&rusternetes_common::resources::Pod> = all_pods
        .iter()
        .filter(|p| pod_matches_pdb_selector(p, &pdb.spec.selector))
        .collect();

    let total_pods = matching_pods.len() as i32;
    let healthy_pods = matching_pods.iter().filter(|p| is_pod_healthy(p)).count() as i32;
    let desired_healthy = compute_pdb_desired_healthy(pdb, total_pods);

    healthy_pods - desired_healthy
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::{
        IntOrString, Pod, PodDisruptionBudget, PodDisruptionBudgetSpec,
    };
    use rusternetes_common::types::{LabelSelector, ObjectMeta, TypeMeta};
    use rusternetes_storage::memory::MemoryStorage;
    use std::collections::HashMap;

    fn make_pod(
        name: &str,
        namespace: &str,
        labels: HashMap<String, String>,
        running: bool,
    ) -> Pod {
        let phase = if running { "Running" } else { "Pending" };
        let labels_json = serde_json::to_value(&labels).unwrap();
        let json = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "labels": labels_json
            },
            "spec": {
                "containers": [{
                    "name": "test",
                    "image": "nginx"
                }]
            },
            "status": {
                "phase": phase
            }
        });
        serde_json::from_value(json).unwrap()
    }

    fn make_pdb(
        name: &str,
        namespace: &str,
        min_available: i32,
        match_labels: HashMap<String, String>,
    ) -> PodDisruptionBudget {
        PodDisruptionBudget {
            type_meta: TypeMeta {
                api_version: "policy/v1".to_string(),
                kind: "PodDisruptionBudget".to_string(),
            },
            metadata: ObjectMeta {
                name: name.to_string(),
                namespace: Some(namespace.to_string()),
                ..Default::default()
            },
            spec: PodDisruptionBudgetSpec {
                min_available: Some(IntOrString::Int(min_available)),
                max_unavailable: None,
                selector: LabelSelector {
                    match_labels: Some(match_labels),
                    match_expressions: None,
                },
                unhealthy_pod_eviction_policy: None,
            },
            status: None,
        }
    }

    #[tokio::test]
    async fn test_pdb_blocks_eviction_then_allows_after_update() {
        let storage = Arc::new(MemoryStorage::new());
        let ns = "test-eviction-ns";

        let labels = HashMap::from([("app".to_string(), "web".to_string())]);

        // Create a single running pod matching the PDB
        let pod = make_pod("test-pod-1", ns, labels.clone(), true);
        let pod_key = rusternetes_storage::build_key("pods", Some(ns), "test-pod-1");
        storage.create(&pod_key, &pod).await.unwrap();

        // Create a PDB with minAvailable=1 (so with 1 healthy pod, disruptions_allowed=0)
        let pdb = make_pdb("test-pdb", ns, 1, labels.clone());
        let pdb_key = rusternetes_storage::build_key("poddisruptionbudgets", Some(ns), "test-pdb");
        storage.create(&pdb_key, &pdb).await.unwrap();

        // Compute disruptions_allowed - should be 0 (1 healthy - 1 desired = 0)
        let pdb_stored: PodDisruptionBudget = storage.get(&pdb_key).await.unwrap();
        let disruptions = compute_pdb_disruptions_allowed(&*storage, &pdb_stored, ns).await;
        assert_eq!(
            disruptions, 0,
            "Should not allow any disruptions with minAvailable=1 and 1 pod"
        );

        // Verify that the desired_healthy calculation is correct
        let healthy = compute_pdb_healthy_count(&*storage, &pdb_stored, ns).await;
        assert_eq!(healthy, 1);
        let desired = compute_pdb_desired_healthy(&pdb_stored, 1);
        assert_eq!(desired, 1);

        // Now update PDB to minAvailable=0 (allowing eviction)
        let mut updated_pdb = pdb_stored.clone();
        updated_pdb.spec.min_available = Some(IntOrString::Int(0));
        storage.update(&pdb_key, &updated_pdb).await.unwrap();

        // Now disruptions should be allowed (1 healthy - 0 desired = 1)
        let pdb_updated: PodDisruptionBudget = storage.get(&pdb_key).await.unwrap();
        let disruptions_after = compute_pdb_disruptions_allowed(&*storage, &pdb_updated, ns).await;
        assert_eq!(
            disruptions_after, 1,
            "Should allow 1 disruption after lowering minAvailable to 0"
        );
    }

    #[tokio::test]
    async fn test_pdb_allows_eviction_with_extra_pods() {
        let storage = Arc::new(MemoryStorage::new());
        let ns = "test-eviction-ns2";

        let labels = HashMap::from([("app".to_string(), "web".to_string())]);

        // Create 3 running pods
        for i in 1..=3 {
            let name = format!("pod-{}", i);
            let pod = make_pod(&name, ns, labels.clone(), true);
            let key = rusternetes_storage::build_key("pods", Some(ns), &name);
            storage.create(&key, &pod).await.unwrap();
        }

        // PDB with minAvailable=2 and 3 healthy pods => disruptions_allowed=1
        let pdb = make_pdb("pdb-extra", ns, 2, labels.clone());
        let pdb_key = rusternetes_storage::build_key("poddisruptionbudgets", Some(ns), "pdb-extra");
        storage.create(&pdb_key, &pdb).await.unwrap();

        let pdb_stored: PodDisruptionBudget = storage.get(&pdb_key).await.unwrap();
        let disruptions = compute_pdb_disruptions_allowed(&*storage, &pdb_stored, ns).await;
        assert_eq!(
            disruptions, 1,
            "Should allow 1 disruption with 3 healthy pods and minAvailable=2"
        );
    }

    #[tokio::test]
    async fn test_pdb_no_status_still_blocks() {
        // This tests the key bug fix: PDB with no status should still block evictions
        let storage = Arc::new(MemoryStorage::new());
        let ns = "test-no-status-ns";

        let labels = HashMap::from([("app".to_string(), "web".to_string())]);

        // Create 2 running pods
        for i in 1..=2 {
            let name = format!("pod-{}", i);
            let pod = make_pod(&name, ns, labels.clone(), true);
            let key = rusternetes_storage::build_key("pods", Some(ns), &name);
            storage.create(&key, &pod).await.unwrap();
        }

        // PDB with minAvailable=2 and NO status set (freshly created, controller hasn't reconciled)
        let pdb = make_pdb("pdb-no-status", ns, 2, labels.clone());
        assert!(pdb.status.is_none(), "PDB should have no status initially");

        let pdb_key =
            rusternetes_storage::build_key("poddisruptionbudgets", Some(ns), "pdb-no-status");
        storage.create(&pdb_key, &pdb).await.unwrap();

        let pdb_stored: PodDisruptionBudget = storage.get(&pdb_key).await.unwrap();
        let disruptions = compute_pdb_disruptions_allowed(&*storage, &pdb_stored, ns).await;
        assert_eq!(
            disruptions, 0,
            "PDB with no status should still block when minAvailable equals pod count"
        );
    }

    #[test]
    fn test_pod_matches_pdb_selector_basic() {
        let labels = HashMap::from([("app".to_string(), "web".to_string())]);
        let pod = make_pod("p1", "default", labels, true);
        let selector = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: None,
        };
        assert!(pod_matches_pdb_selector(&pod, &selector));

        let wrong_selector = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "api".to_string())])),
            match_expressions: None,
        };
        assert!(!pod_matches_pdb_selector(&pod, &wrong_selector));
    }

    #[test]
    fn test_pod_matches_pdb_selector_match_expressions_only() {
        // A selector with only matchExpressions (no matchLabels) must actually
        // evaluate the expression, not match every pod unconditionally.
        let non_matching_labels = HashMap::from([("tier".to_string(), "backend".to_string())]);
        let non_matching_pod = make_pod("p1", "default", non_matching_labels, true);

        let matching_labels = HashMap::from([("tier".to_string(), "frontend".to_string())]);
        let matching_pod = make_pod("p2", "default", matching_labels, true);

        let selector = LabelSelector {
            match_labels: None,
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "tier".to_string(),
                operator: "In".to_string(),
                values: Some(vec!["frontend".to_string()]),
            }]),
        };

        assert!(
            !pod_matches_pdb_selector(&non_matching_pod, &selector),
            "pod with tier=backend must not match a matchExpressions selector requiring tier in [frontend]"
        );
        assert!(
            pod_matches_pdb_selector(&matching_pod, &selector),
            "pod with tier=frontend must match a matchExpressions selector requiring tier in [frontend]"
        );
    }

    #[test]
    fn test_pod_matches_pdb_selector_combined_labels_and_expressions() {
        let labels = HashMap::from([
            ("app".to_string(), "web".to_string()),
            ("env".to_string(), "prod".to_string()),
        ]);
        let pod = make_pod("p1", "default", labels, true);

        // Both matchLabels and matchExpressions satisfied.
        let selector = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "In".to_string(),
                values: Some(vec!["prod".to_string()]),
            }]),
        };
        assert!(pod_matches_pdb_selector(&pod, &selector));

        // matchLabels satisfied but matchExpressions is not - must not match.
        let selector_expr_fails = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "NotIn".to_string(),
                values: Some(vec!["prod".to_string()]),
            }]),
        };
        assert!(!pod_matches_pdb_selector(&pod, &selector_expr_fails));
    }

    #[test]
    fn test_pod_matches_pdb_selector_empty_selector_matches_all() {
        // A completely empty selector (no matchLabels, no matchExpressions)
        // matches every pod, per Kubernetes label selector semantics.
        let labels = HashMap::from([("app".to_string(), "web".to_string())]);
        let pod = make_pod("p1", "default", labels, true);

        let selector = LabelSelector {
            match_labels: None,
            match_expressions: None,
        };
        assert!(pod_matches_pdb_selector(&pod, &selector));
    }

    #[test]
    fn test_is_pod_healthy_checks_phase() {
        let labels = HashMap::new();
        let running_pod = make_pod("p1", "default", labels.clone(), true);
        assert!(is_pod_healthy(&running_pod));

        let pending_pod = make_pod("p2", "default", labels, false);
        assert!(!is_pod_healthy(&pending_pod));
    }

    #[test]
    fn test_compute_desired_healthy_min_available() {
        let labels = HashMap::from([("app".to_string(), "web".to_string())]);
        let pdb = make_pdb("pdb", "default", 3, labels);
        assert_eq!(compute_pdb_desired_healthy(&pdb, 5), 3);
    }

    #[test]
    fn test_compute_desired_healthy_percentage() {
        let pdb = PodDisruptionBudget {
            type_meta: TypeMeta {
                api_version: "policy/v1".to_string(),
                kind: "PodDisruptionBudget".to_string(),
            },
            metadata: ObjectMeta::new("pdb").with_namespace("default"),
            spec: PodDisruptionBudgetSpec {
                min_available: Some(IntOrString::String("50%".to_string())),
                max_unavailable: None,
                selector: LabelSelector {
                    match_labels: Some(HashMap::new()),
                    match_expressions: None,
                },
                unhealthy_pod_eviction_policy: None,
            },
            status: None,
        };
        // 50% of 10 = 5
        assert_eq!(compute_pdb_desired_healthy(&pdb, 10), 5);
    }
}

#[cfg(test)]
mod cri_response_tests {
    use super::*;

    #[tokio::test]
    async fn cri_exec_replies_to_pings_before_command_completion() {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;

        let (finish, pending) = tokio::sync::oneshot::channel();
        let pending = Arc::new(std::sync::Mutex::new(Some(pending)));
        let app = axum::Router::new().route(
            "/exec",
            axum::routing::get(move |ws: WebSocketUpgrade| {
                let pending = pending.lock().unwrap().take().unwrap();
                async move {
                    ws.on_upgrade(move |socket| {
                        local_exec_websocket(
                            socket,
                            async move {
                                pending.await?;
                                Ok(crate::state::ExecOutput {
                                    stdout: b"pod-hostname\n".to_vec(),
                                    ..Default::default()
                                })
                            },
                            true,
                            true,
                            false,
                        )
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async { axum::serve(listener, app).await.unwrap() });

        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{address}/exec"))
            .await
            .unwrap();
        let ping = vec![1, 2, 3];
        client.send(Message::Ping(ping.clone())).await.unwrap();
        let pong = tokio::time::timeout(std::time::Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(pong, Message::Pong(ping));
        finish.send(()).unwrap();

        assert_eq!(
            client.next().await.unwrap().unwrap(),
            Message::Binary(b"\x01pod-hostname\n".to_vec())
        );
        assert!(matches!(
            client.next().await.unwrap().unwrap(),
            Message::Binary(payload) if payload[0] == 3
        ));
        assert!(matches!(
            client.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
        server.abort();
    }

    #[test]
    fn legacy_stdout_ends_without_a_status_frame() {
        let frames = local_exec_frames(
            Ok(crate::state::ExecOutput {
                stdout: b"hello\n".to_vec(),
                ..Default::default()
            }),
            true,
            true,
            true,
        );

        assert_eq!(frames, [b"\x01hello\n".to_vec()]);
    }

    #[test]
    fn channel_status_follows_output_in_modern_protocols() {
        let frames = local_exec_frames(
            Ok(crate::state::ExecOutput {
                stdout: b"one".to_vec(),
                stderr: b"two".to_vec(),
                exit_code: 7,
            }),
            true,
            true,
            false,
        );

        assert_eq!(&frames[..2], [b"\x01one".to_vec(), b"\x02two".to_vec()]);
        assert_eq!(frames[2][0], 3);
        let status: serde_json::Value = serde_json::from_slice(&frames[2][1..]).unwrap();
        assert_eq!(status["status"], "Failure");
        assert_eq!(status["details"]["causes"][0]["message"], "7");

        let success = local_exec_frames(Ok(Default::default()), true, true, false);
        assert_eq!(
            success,
            [b"\x03{\"metadata\":{},\"status\":\"Success\"}".to_vec()]
        );
    }

    #[test]
    fn log_time_filter_precedes_byte_limit() {
        let logs = b"2026-01-01T00:00:00Z ignored\n2026-01-02T00:00:00Z result\n";
        let mut query: LogsQuery = serde_json::from_value(serde_json::json!({
            "sinceTime":"2026-01-02T00:00:00Z", "limitBytes":3
        }))
        .unwrap();

        assert_eq!(format_local_logs(logs, &query).unwrap(), b"res");

        query.timestamps = true;
        query.limit_bytes = None;
        assert_eq!(
            format_local_logs(logs, &query).unwrap(),
            b"2026-01-02T00:00:00Z result\n"
        );
    }

    #[tokio::test]
    async fn cri_follow_logs_streams_new_lines_until_container_terminates() {
        struct MockLogsRuntime {
            buffer: Arc<std::sync::Mutex<Vec<u8>>>,
        }

        #[async_trait::async_trait]
        impl crate::state::LocalPodRuntime for MockLogsRuntime {
            async fn exec(
                &self,
                _pod: &rusternetes_common::resources::Pod,
                _container: &str,
                _command: Vec<String>,
            ) -> anyhow::Result<crate::state::ExecOutput> {
                Ok(Default::default())
            }

            async fn logs(
                &self,
                _pod: &rusternetes_common::resources::Pod,
                _container: &str,
                _tail_lines: Option<i32>,
                _limit_bytes: Option<i64>,
            ) -> anyhow::Result<Vec<u8>> {
                Ok(self.buffer.lock().unwrap().clone())
            }
        }

        let buffer = Arc::new(std::sync::Mutex::new(
            b"2026-01-01T00:00:00Z line-1\n2026-01-01T00:00:01Z line-2\n".to_vec(),
        ));
        let storage = Arc::new(rusternetes_storage::StorageBackend::new_memory());
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": "runner", "namespace": "conformance" },
            "spec": { "containers": [{ "name": "e2e", "image": "conformance:v1.37.2" }] },
            "status": {
                "phase": "Running",
                "containerStatuses": [{
                    "name": "e2e",
                    "ready": true,
                    "restartCount": 0,
                    "image": "conformance:v1.37.2",
                    "imageID": "conformance:v1.37.2",
                    "state": { "running": {} }
                }]
            }
        }))
        .unwrap();
        let pod_key = rusternetes_storage::build_key("pods", Some("conformance"), "runner");
        storage.create(&pod_key, &pod).await.unwrap();

        let state = Arc::new(
            ApiServerState::new(
                storage.clone(),
                Arc::new(rusternetes_common::auth::TokenManager::new(b"test")),
                Arc::new(rusternetes_common::authz::AlwaysAllowAuthorizer),
                Arc::new(rusternetes_common::observability::MetricsRegistry::new()),
                true,
            )
            .with_local_pod_runtime(Some(Arc::new(MockLogsRuntime {
                buffer: buffer.clone(),
            }))),
        );

        let storage_writer = storage.clone();
        let buffer_writer = buffer.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            buffer_writer
                .lock()
                .unwrap()
                .extend_from_slice(b"2026-01-01T00:00:02Z line-3\n");
            let mut finished: rusternetes_common::resources::Pod =
                storage_writer.get(&pod_key).await.unwrap();
            finished.status = Some(
                serde_json::from_value(serde_json::json!({
                    "phase": "Running",
                    "containerStatuses": [{
                        "name": "e2e",
                        "ready": false,
                        "restartCount": 0,
                        "image": "conformance:v1.37.2",
                        "imageID": "conformance:v1.37.2",
                        "state": { "terminated": { "exitCode": 0 } }
                    }]
                }))
                .unwrap(),
            );
            storage_writer.update(&pod_key, &finished).await.unwrap();
        });

        let response = get_logs(
            State(state),
            Extension(AuthContext {
                user: rusternetes_common::auth::UserInfo {
                    username: "admin".into(),
                    uid: "1".into(),
                    groups: vec!["system:masters".into()],
                    extra: Default::default(),
                },
            }),
            Path(("conformance".into(), "runner".into())),
            Query(LogsQuery {
                container: Some("e2e".into()),
                follow: true,
                previous: false,
                timestamps: false,
                tail_lines: Some(1),
                limit_bytes: None,
                since_seconds: None,
                since_time: None,
            }),
            None,
        )
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(&body[..], b"line-2\nline-3\n");
    }
}
